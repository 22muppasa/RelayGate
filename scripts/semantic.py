"""Offline shadow experiment. No user traffic, model generation or serving changes."""
from pathlib import Path
import hashlib
import json
import urllib.request

import numpy as np
import onnxruntime as ort
from tokenizers import Tokenizer

ROOT = Path(__file__).resolve().parents[1]
REVISION = "1110a243fdf4706b3f48f1d95db1a4f5529b4d41"
BASE = "https://huggingface.co/sentence-transformers/all-MiniLM-L6-v2/resolve/"


def asset(name, digest):
    path = ROOT / ".run" / Path(name).name
    path.parent.mkdir(exist_ok=True)
    if not path.exists():
        with urllib.request.urlopen(BASE + REVISION + "/" + name, timeout=120) as r:
            data = r.read()
        if hashlib.sha256(data).hexdigest() != digest:
            raise ValueError("Unexpected download")
        path.write_bytes(data)
    if hashlib.sha256(path.read_bytes()).hexdigest() != digest:
        raise ValueError("Unexpected asset checksum")
    return str(path)


def embed(sentences):
    tokenizer = Tokenizer.from_file(asset("tokenizer.json",
        "be50c3628f2bf5bb5e3a7f17b1f74611b2561a3a27eeab05e5aa30f411572037"))
    tokenizer.enable_padding()
    batch = tokenizer.encode_batch(sentences)
    mask = np.array([e.attention_mask for e in batch], dtype=np.int64)
    inputs = dict(input_ids=np.array([e.ids for e in batch], dtype=np.int64),
                  attention_mask=mask, token_type_ids=np.zeros_like(mask))
    options = ort.SessionOptions()
    options.intra_op_num_threads = 2
    model = ort.InferenceSession(asset("onnx/model.onnx",
        "6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452"),
        sess_options=options, providers=["CPUExecutionProvider"])
    states = model.run(None, inputs)[0]
    pooled = (states * mask[..., None]).sum(axis=1) / mask.sum(axis=1, keepdims=True)
    return pooled / np.linalg.norm(pooled, axis=1, keepdims=True)


def main():
    triples = json.loads((ROOT / "benchmarks/pairs.json").read_text())
    vectors = embed([text for row in triples for text in row]).reshape(len(triples), 3, -1)
    cases = []
    # Each independent trial seeds a single entry and probes it three times.
    for row, v in zip(triples, vectors):
        for i, kind in enumerate(("repeat", "paraphrase", "changed_intent")):
            cases.append(dict(cached=row[0], query=row[i], label=kind,
                              reusable=i != 2, cosine=float(v[0] @ v[i])))
    results = {}
    for name, test in [
        ("off", lambda c: False),
        ("exact", lambda c: c["cached"] == c["query"]),
        *[(str(n), lambda c, n=n: c["cosine"] >= n) for n in (.80, .85, .90, .95, .99)]
    ]:
        hits = [c for c in cases if test(c)]
        results[name] = dict(hits=len(hits), unsafe_hits=sum(not c["reusable"] for c in hits),
                             paraphrases=sum(c["label"] == "paraphrase" for c in hits))
    for case in cases:
        case["cosine"] = round(case["cosine"], 6)
    print(json.dumps(dict(revision=REVISION, results=results, cases=cases), indent=2))


if __name__ == "__main__":
    main()
