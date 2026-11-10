#!/usr/bin/env python3
"""Score results.tsv: named-term accuracy and word error rate, per model and bias.

A named term counts as right when the normalized transcript contains the
normalized term (or one of its listed spoken forms). Normalization lowercases,
turns hyphens and punctuation into spaces, and spells a few digits as words.
"""
import csv
import re
import sys
from collections import defaultdict

TERMS = {
    "p01": ["fusiform", "claude"],
    "p02": ["thalamus", "pi runner"],
    "p03": ["cingulate"],
    "p04": ["broca", "conformance kit", "ovh one|ovh 1"],
    "p05": ["magic context", "historian"],
    "p06": ["astrocyte"],
    "p07": ["entorhinal"],
    "p08": ["occipital"],
    "p09": ["striatum"],
    "p10": ["claustrum", "plexus"],
    "p11": ["ck motor", "vcpus"],
    "p12": ["engram", "basal"],
    "p13": ["aft", "oh my pi"],
    "p14": ["wernicke", "ufuk"],
    "p15": ["callosum", "insula"],
    "p16": ["synapse"],
    "p17": ["cerebellum"],
    "p18": ["alfonso", "llm runner"],
    "p19": ["subconscious"],
    "p20": ["fusiform", "astrocyte", "opus"],
}
NUM = {"1": "one", "4": "four", "28": "twenty eight", "20": "twenty"}


def norm(text):
    t = text.lower().replace("-", " ")
    t = re.sub(r"[^a-z0-9 ]", " ", t)
    words = [NUM.get(w, w) for w in t.split()]
    return " ".join(words)


def wer(ref, hyp):
    r, h = ref.split(), hyp.split()
    d = list(range(len(h) + 1))
    for i in range(1, len(r) + 1):
        prev, d[0] = d[0], i
        for j in range(1, len(h) + 1):
            cur = d[j]
            d[j] = min(d[j] + 1, d[j - 1] + 1, prev + (r[i - 1] != h[j - 1]))
            prev = cur
    return d[len(h)], len(r)


def main():
    phrases = {}
    with open("phrases.tsv") as f:
        for row in csv.DictReader(f, delimiter="\t"):
            phrases[row["id"]] = row["text"]
    stats = defaultdict(lambda: [0, 0, 0, 0])  # term hits, terms, word errs, words
    per_term = defaultdict(lambda: [0, 0])
    paths = [a for a in sys.argv[1:] if not a.startswith("--")] or ["results.tsv"]
    rows = []
    for path in paths:
        with open(path) as f:
            rows += list(csv.DictReader(f, delimiter="\t", quoting=csv.QUOTE_NONE))
    if True:
        for row in rows:
            key = (row["model"], row["bias"])
            hyp = " " + norm(row["text"]) + " "
            s = stats[key]
            for term in TERMS[row["phrase"]]:
                ok = any(" " + norm(v) + " " in hyp for v in term.split("|"))
                s[0] += ok
                s[1] += 1
                pt = per_term[(row["model"], row["bias"], term.split("|")[0])]
                pt[0] += ok
                pt[1] += 1
            e, n = wer(norm(phrases[row["phrase"]]), norm(row["text"]))
            s[2] += e
            s[3] += n
    print("model\tbias\tnamed terms right\tword error rate")
    for (model, bias), (hit, tot, e, n) in sorted(stats.items()):
        print(f"{model}\t{bias}\t{hit}/{tot} ({100 * hit / tot:.0f}%)\t{100 * e / n:.1f}%")
    if "--terms" in sys.argv:
        print("\nmodel\tbias\tterm\tright of 5")
        for (model, bias, term), (hit, tot) in sorted(per_term.items()):
            print(f"{model}\t{bias}\t{term}\t{hit}/{tot}")


if __name__ == "__main__":
    main()
