"""The main script to generate Open English Termnet from Wikidata and OEWN"""
import yaml
from tqdm import tqdm
from collections import defaultdict
import sqlite3
import json
import csv
import os
import pickle
import argparse
from open_english_namenet import WIKIDATA_DB, WORDNET_SOURCE, load_wordnet_data, load_deprecations, make_ssid_resolver, fetch_in_chunks, read_wikidata_with_prop_vals, WikidataCache, get_labels_and_defn, oewn_extract, wikidata_extract
from glob import glob


def find_clashes(members, unlinked_lemmas):
    """
    Find lemmas in `members` that already occur in an OEWN synset that has no
    Wikidata link. Returns a list of (lemma, synset ID) pairs.
    """
    return [(lemma, ssid) for lemma in members for ssid in unlinked_lemmas.get(lemma, [])]

# Generated files are lexicographer files for names; EWE requires the "name." prefix for
# part of speech "e", and "namenet_" keeps them from overwriting OEWN's own name.*.yaml files
LEXFILE_PREFIX = "name.namenet_"
MISC_LEXFILE = LEXFILE_PREFIX + "misc.yaml"


def consolidate_files(output_folder, min_size):
    """Delete empty generated lexicographer files and merge files smaller than min_size
    bytes into one miscellaneous file. Returns (n_empty, n_merged)."""
    paths = sorted(glob(f"{output_folder}/{LEXFILE_PREFIX}*.yaml"))
    n_empty, small = 0, []
    for path in paths:
        size = os.path.getsize(path)
        if size == 0:
            os.remove(path)
            n_empty += 1
        elif size < min_size and os.path.basename(path) != MISC_LEXFILE:
            small.append(path)
    if small:
        # Entries are unique per file (each Wikidata item is written once), so the YAML
        # mappings can simply be concatenated
        with open(f"{output_folder}/{MISC_LEXFILE}", "w", encoding="utf-8") as out:
            for path in small:
                with open(path, encoding="utf-8") as f:
                    text = f.read()
                out.write(text if text.endswith("\n") else text + "\n")
                os.remove(path)
    return n_empty, len(small)


def process_entry(qid, cursor, hyps, wd2entry, f, lexfiles, addendum, lemmas=[], inst=True, mero=[],
                  unlinked_lemmas=None, clash_log=None):
    """
    Create (or add to) the entry for a Wikidata item. A new synset is not
    created if any of its lemmas is already in an OEWN synset without a
    Wikidata link (e.g., 'September'), as it is probably the same concept;
    such clashes are appended to `clash_log` as (qid, lemma, OEWN synset).
    """
    label, definition = get_labels_and_defn(qid, cursor)
    if label == [] or definition == "":
        return (None, None)
    if qid in wd2entry:
        ssid, _ = wd2entry[qid]
        lexfile = lexfiles[ssid]
        if lexfile not in addendum:
            print(f"Creating addendum for {lexfile}")
            addendum[lexfile] = {}
        if ssid not in addendum[lexfile]:
            addendum[lexfile][ssid] = {}
        data = addendum[lexfile][ssid]
        data.setdefault("definition", []).append(definition)
        if inst:
            if "instance_hypernym" not in data:
                data["instance_hypernym"] = []
            data["instance_hypernym"].extend(hyps)
            data["instance_hypernym"] = list(set(data["instance_hypernym"]))
        else:
            if "hypernym" not in data:
                data["hypernym"] = []
            data["hypernym"].extend(hyps)
            data["hypernym"] = list(set(data["hypernym"]))
        if not lemmas:
            for l in label:
                if l not in data.get("members", []):
                    data.setdefault("members", []).append(l)
        for l in lemmas:
            if l not in data.get("members", []):
                data.setdefault("members",[]).append(l)
        if "mero_member" in data:
            data["mero_member"].extend(mero)
            data["mero_member"] = list(set(data["mero_member"]))
        else:
            if mero:
                data["mero_member"] = list(set(mero))
        return (ssid, data)
    else:
        clashes = find_clashes(lemmas if lemmas else label, unlinked_lemmas or {})
        if clashes:
            if clash_log is not None:
                clash_log.extend((qid, lemma, ssid) for lemma, ssid in clashes)
            return (None, None)
        new_id = qid + "-e"
        if inst:
            entry = {
                "definition": [definition],
                "instance_hypernym": hyps,
                "members": lemmas if lemmas else label,
                "partOfSpeech": "e",
                "wikidata": qid
            }
        else:
            entry = {
                "definition": [definition],
                "hypernym": hyps,
                "members": lemmas if lemmas else label,
                "partOfSpeech": "e",
                "wikidata": qid
            }
        if mero:
            entry["mero_member"] = list(set(mero))
        # Empty means "deliberately no ILI"; without it, EWE marks the synset as a
        # proposed new ILI concept (ili="in")
        entry["ili"] = ""
        yaml.dump({new_id: entry}, f, sort_keys=False)
        return new_id, entry

def is_hyp(ssid1, ssid2, hyps):
    """
    Is ssid2 a hypernym of ssid1? `hyps` is the transitive closure of the
    hypernym relation (see `calculate_transitive_hyps`), so this is a lookup.
    (Recursing through the closure, as was done before, took milliseconds per
    call and made humans take 16 hours.)
    """
    return ssid2 in hyps.get(ssid1, ())

def dedupe_hyps(wn_hyps, hyps):
    wn_hyps = sorted(list(set(wn_hyps)))
    wn_hyps = [wh for wh in wn_hyps
               if not any(is_hyp(wh2, wh, hyps) for wh2 in wn_hyps if wh2 != wh)]
    return wn_hyps

def find_taxon_hyps(qid, wdc, wd2hypernym, rank, seen=set()):
    if qid in seen:
        return []
    seen.add(qid)
    if qid in wd2hypernym:
        if rank == "":
            return [wd2hypernym[qid]]
        else:
            return [h[0] for h in wd2hypernym[qid] if rank in h[1]]
    data = wdc.get_properties(qid)
    if data is None:
        print(f"No properties for {qid}")
        return []
    if "P171" not in data:
        return []
    return [t for parent in data["P171"] for t in find_taxon_hyps(parent, wdc, wd2hypernym, rank, seen)]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Generate Open English Termnet from Wikidata and OEWN.")
    parser.add_argument("--output_folder", type=str, help="Output file path", default="data")
    parser.add_argument("--oewn", type=str, help="Path to OEWN data", default=WORDNET_SOURCE)
    parser.add_argument("--wd", type=str, help="Path to Wikidata database", default=WIKIDATA_DB)
    parser.add_argument("--overlaps", type=str, help="Path to manually anntoated overlaps", default="overlaps_evaluated.csv")
    parser.add_argument("--linked_occupations", type=str, help="Path to manually annotated occupations", default="linked_occupations_reviewed.csv")
    parser.add_argument("--taxon_ssids", type=str, help="Path to manually annotated taxon SSIDs", default="taxon_ssids_reviewed.csv")
    parser.add_argument("--taxon2common", type=str, help="Path to taxon to common names", default="taxon2common_reviewed.csv")
    parser.add_argument("--skip_overlaps", action="store_true", help="Skip processing overlaps")
    parser.add_argument("--skip_humans", action="store_true", help="Skip processing humans")
    parser.add_argument("--skip_taxons", action="store_true", help="Skip processing taxons")
    parser.add_argument("--min_file_size", type=int, default=100000, help="Merge generated files smaller than this many bytes into one miscellaneous file (0 to disable)")
    parser.add_argument("--update_addendums", action="store_true", help="Update addendums")
    args = parser.parse_args()

    # Load WordNet data
    wikidata_links, hyps, wn_lemmas, wd2entry, lexfiles, unlinked_lemmas = load_wordnet_data(with_wd2data=True, with_lexfiles=True, wordnet_source=args.oewn, with_unlinked_lemmas=True)
    clash_log = []

    # IDs in the manually reviewed files may predate OEWN changes (names are now '-e', merged synsets are deprecated)
    resolve_ssid = make_ssid_resolver(set(wn_lemmas), load_deprecations(args.oewn))
    unresolved_ssids = defaultdict(set)

    def resolve_reviewed(ssid, source):
        resolved = resolve_ssid(ssid)
        if resolved is None and ssid:
            unresolved_ssids[source].add(ssid)
        return resolved


    # Invert wd2entry to entry2wd
    entry2wd = {}
    for wd, (ssid, data) in wd2entry.items():
        entry2wd[ssid] = wd

    db = sqlite3.connect(args.wd)
    cursor = db.cursor()
    wdc = WikidataCache(cursor)

    output_folder = f"{args.output_folder}/automatic"
    addendum_folder = f"{args.output_folder}/addendum"
    os.makedirs(output_folder, exist_ok=True)

    # Load addendums
    addendums = {}
    for file in tqdm(glob(f"{addendum_folder}/*.yaml"), desc="Loading addendums"):
        filename = file.split("/")[-1]
        with open(file, "r", encoding="utf-8") as f:
            data = yaml.load(f, Loader=yaml.CLoader)
            addendums[filename] = data

    if not args.skip_overlaps:
        overlaps_by_wikidata = defaultdict(list)
        overlaps_by_oewn = defaultdict(list)

        # Read overlaps which states which Wikidata parents map to which OEWN synsets
        with open(args.overlaps, "r") as f:
            reader = csv.DictReader(f)
            for row in reader:
                if row["Accept"].strip().upper() == "TRUE":
                    oewn_id = resolve_reviewed(oewn_extract(row["SSID"].strip()), args.overlaps)
                    wikidata_id = wikidata_extract(row["QID"])
                    if oewn_id is None:
                        continue
                    overlaps_by_wikidata[wikidata_id].append(oewn_id)
                    overlaps_by_oewn[oewn_id].append(wikidata_id)


        print(len(overlaps_by_wikidata), "Wikidata items with overlaps")

        # Read Wikidata P31 (instance of) property values for all Wikidata items which have overlaps
        wikidata_props = read_wikidata_with_prop_vals(cursor, "P31", overlaps_by_wikidata.keys(), "overlap_instances")

        # Humans and taxa are processed separately below
        wdc.prefetch({e for entities in wikidata_props.values() for e, superclazzes in entities.items()
                     if "Q5" not in superclazzes and "Q16521" not in superclazzes})

        seen = set()
        lemma_files = set()

        print("Human in set", "Q5" in overlaps_by_wikidata)

        # For each OEWN synset with overlaps, create entries for all Wikidata items which map to it
        for wn_hyp, wds in tqdm(overlaps_by_oewn.items(), desc="Processing OEWN synsets", position=0):
            lemma = wn_lemmas[wn_hyp].replace(' ', '_').lower()
            if "," in lemma:
                lemma = lemma.split(",")[0]
            # Several synsets can share a lemma, so only truncate the file the first time
            lemma_path = f"{output_folder}/{LEXFILE_PREFIX}{lemma}.yaml"
            with open(lemma_path, "a" if lemma_path in lemma_files else "w") as f1:
                lemma_files.add(lemma_path)
                for wd in wds:
                    for entity, superclazzes in tqdm(wikidata_props.get(wd, {}).items(), desc=f"Processing {lemma} -> {wd}", position=1, leave=False):
                        if entity in seen:
                            continue
                        seen.add(entity)
                        if "Q5" in superclazzes or "Q16521" in superclazzes:
                            continue
                        wn_hyps = [wh for superclazz in superclazzes for wh in overlaps_by_wikidata.get(superclazz, [])]
                        wn_hyps = dedupe_hyps(wn_hyps, hyps)
                        process_entry(entity, wdc, wn_hyps, wd2entry, f1, lexfiles, addendums, unlinked_lemmas=unlinked_lemmas, clash_log=clash_log)
                        #new_id, entry = make_entry(entity, cursor, wn_hyps, wd2entry)
                        #write_entry(f1, new_id, entry, args.curated)


    if not args.skip_humans:
        occupation_by_qid = defaultdict(list)

        with open(args.linked_occupations, "r") as f:
            reader = csv.DictReader(f)
            for row in reader:
                qid = wikidata_extract(row["QID"])
                oewn = resolve_reviewed(oewn_extract(row["Linked"]), args.linked_occupations)
                if oewn is not None:
                    occupation_by_qid[qid].append(oewn)

        wikidata_props = read_wikidata_with_prop_vals(cursor, "P31", ["Q5"], "human_instances")

        with open(f"{output_folder}/{LEXFILE_PREFIX}human.yaml", "w") as f:
            for entity, superclazzes in tqdm(wdc.iterate(wikidata_props.get("Q5", {}).items(), properties=["P21", "P106"]),
                                             desc="Processing humans", total=len(wikidata_props.get("Q5", {}))):
                data = wdc.get_properties(entity)
                if data is None:
                    continue
                
                wn_hyps = ["02474924-n"]
                if "P21" in data and "Q6581097" in data["P21"]:
                    wn_hyps.append("09647338-n")
                elif "P21" in data and "Q6581072" in data["P21"]:
                    wn_hyps.append("09642198-n")
            
                if "P106" in data:
                    wn_hyps.extend([wh 
                                 for occ in data["P106"]
                                 for wh in occupation_by_qid.get(occ, [])])

                wn_hyps = dedupe_hyps(wn_hyps, hyps)

                process_entry(entity, wdc, wn_hyps, wd2entry, f, lexfiles, addendums, unlinked_lemmas=unlinked_lemmas, clash_log=clash_log)

    if not args.skip_taxons:
        wikidata_props = read_wikidata_with_prop_vals(cursor, "P31", ["Q16521"], "taxon_instances")

        wdc.clear()
        wdc.prefetch(wikidata_props.get("Q16521", {}).keys(), labels=False, properties=["P171", "P105"], data_properties=["P225"])

        wd2hypernym = defaultdict(list)

        with open(args.taxon_ssids, "r") as f:
            reader = csv.DictReader(f)
            taxon_ssids_by_qid = defaultdict(list)
            for row in reader:
                if len(row["Wikidata"].strip()) > 2:
                    qids = [wikidata_extract(qid.strip()) for qid in row["Wikidata"].strip().split(",")]
                    oewn = resolve_reviewed(oewn_extract(row["SSID"].strip()), args.taxon_ssids)
                    if oewn is None:
                        continue
                    for qid in qids:
                        wd2hypernym[qid].append((oewn, row["Lemma"].strip()))

        taxon2common = {}

        with open(args.taxon2common, "r") as f:
            reader = csv.DictReader(f)
            for row in reader:
                taxon_ssid = resolve_reviewed(oewn_extract(row["SSID 1"].strip()), args.taxon2common)
                common_ssid = resolve_reviewed(oewn_extract(row["SSID 2"].strip()), args.taxon2common)
                if row["Accept"] == "TRUE" and taxon_ssid in entry2wd and common_ssid:
                    if entry2wd[taxon_ssid] in taxon2common:
                        print(f"Warning: Duplicate taxon {taxon_ssid} as {common_ssid} and {taxon2common[entry2wd[taxon_ssid]]}")
                    taxon2common[entry2wd[taxon_ssid]] = common_ssid


        children = defaultdict(list)
        skipped_taxon_names = 0

        with open(f"{output_folder}/noun.taxon_working.csv", "w") as f:
            writer = csv.writer(f)
            for entity_superclazzes in tqdm(wikidata_props.get("Q16521", {}).items(), desc="Processing taxons"):
                entity, superclazzes = entity_superclazzes
                data = wdc.get_properties(entity)
                if data is None:
                    print(f"No properties for {entity}")
                    continue

                if "P171" in data:
                    for superclazz in data["P171"]:
                        children[superclazz].append(entity)

                if "P105" not in data:
                    #print(f"No taxon rank for {entity}")
                    continue

                rank_qid = data["P105"][0]

                rank = wdc.get_label(rank_qid)

                if not rank:
                    print(f"No label for rank {rank_qid} of {entity}")
                    continue

                data_props = wdc.get_data_properties(entity)

                if data_props is None:
                    #print(f"No data properties for {entity}")
                    continue

                if "P225" not in data_props:
                    #print(f"No scientific name for {entity}")
                    continue

                # Some scientific names have repeated or stray spaces
                sci_name = " ".join(data_props["P225"][0][0].split())
                if not sci_name:
                    continue

                if " " in sci_name:
                    words = sci_name.split(" ")
                    if not ((len(words) == 2 and words[0][0].isupper() and words[1][0].islower()) or
                            (len(words) == 3 and words[0][0].isupper() and words[1][0].islower() and words[2][0].islower())):
                        # Not a binomial or trinomial (e.g., a hybrid or cultivar)
                        skipped_taxon_names += 1
                        continue
                    wn_hyps = find_taxon_hyps(entity, wdc, taxon2common, "")
                    wn_hyps = dedupe_hyps(wn_hyps, hyps)
                    writer.writerow([entity, sci_name, rank, json.dumps(wn_hyps)])
                else:
                    wn_hyps = find_taxon_hyps(entity, wdc, wd2hypernym, rank)
                    wn_hyps = dedupe_hyps(wn_hyps, hyps)
                    if not wn_hyps:
                        wn_hyps = ["08008892-n"]
                
                    writer.writerow([entity, sci_name, rank, json.dumps(wn_hyps)])

        print(f"Skipped {skipped_taxon_names} taxa whose scientific name is not a binomial or trinomial")

        # The labels and descriptions are needed to write the taxa
        with open(f"{output_folder}/noun.taxon_working.csv", "r") as f_csv:
            taxon_qids = {row[0] for row in csv.reader(f_csv)}
        wdc.clear()
        wdc.prefetch(taxon_qids)

        with open(f"{output_folder}/{LEXFILE_PREFIX}taxon.yaml", "w") as f:
            with open(f"{output_folder}/{LEXFILE_PREFIX}species.yaml", "w") as f_species:
                csv_line_count = sum(1 for line in open(f"{output_folder}/noun.taxon_working.csv"))
                with open(f"{output_folder}/noun.taxon_working.csv", "r") as f_csv:
                    reader = csv.reader(f_csv)

                    for row in tqdm(reader, desc="Writing taxons", total=csv_line_count):
                        entity = row[0]
                        sci_name = row[1]
                        rank = row[2]
                        wn_hyps = json.loads(row[3])
                        if " " in sci_name:
                            process_entry(entity, wdc, wn_hyps, wd2entry, f, lexfiles, addendums,
                                          unlinked_lemmas=unlinked_lemmas, clash_log=clash_log,
                                          inst=False)
                            #new_id, entry = make_entry(entity, cursor, wn_hyps, wd2entry,
                            #                           inst=False)
                            #write_entry(f_species, new_id, entry, args.curated)

                        else:
                            childs = []
                            for c in children.get(entity, []):
                                if c in wd2entry:
                                    childs.append(wd2entry[c][0])
                                elif c in taxon_qids:
                                    # Only children that are generated (some taxa are skipped above)
                                    childs.append(c + "-e")

                            process_entry(entity, wdc, wn_hyps, wd2entry, f, lexfiles, addendums,
                                          unlinked_lemmas=unlinked_lemmas, clash_log=clash_log,
                                          lemmas=[f"{rank} {sci_name}", f"{sci_name}"],
                                          inst=False,
                                          mero=childs)
                            #new_id, entry = make_entry(entity, cursor, wn_hyps, wd2entry,
                            #                           lemmas=[f"{rank} {sci_name}", f"{sci_name}"],
                            #                           inst=False,
                            #                           mero=childs)
                            #write_entry(f, new_id, entry, args.curated)

        os.remove(f"{output_folder}/noun.taxon_working.csv")

    if args.min_file_size > 0:
        n_empty, n_merged = consolidate_files(output_folder, args.min_file_size)
        print(f"Removed {n_empty} empty files and merged {n_merged} small files into {MISC_LEXFILE}")

    for source, ssids in unresolved_ssids.items():
        print(f"Warning: {len(ssids)} synset IDs in {source} do not exist in OEWN and are not deprecated: {sorted(ssids)[:5]}")

    # Report items not generated as they clash with unlinked OEWN synsets
    os.makedirs(output_folder, exist_ok=True)
    with open(f"{output_folder}/skipped_clashes.csv", "w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["QID", "Lemma", "OEWN synset"])
        writer.writerows(clash_log)
    print(f"Skipped {len(set(c[0] for c in clash_log))} Wikidata items whose lemmas clash with unlinked OEWN synsets (see {output_folder}/skipped_clashes.csv)")

    if args.update_addendums:
        os.makedirs(addendum_folder, exist_ok=True)
        for filename, data in addendums.items():
            with open(f"{addendum_folder}/{filename}", "w", encoding="utf-8") as f:
                yaml.dump(data, f, sort_keys=True)
                    


