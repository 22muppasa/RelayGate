# How RelayGate was evaluated

[Full results table](table.md) · [Raw Linux measurements](linux.json) · [Raw Windows measurements](windows.json) · [Load generator](../cmd/bench/main.go)

## What fills the slots?

Two loopback HTTP servers each wait 25 ms before returning the same JSON. A gateway in front of them allows four requests per backend. With no overhead the eight slots could finish about 320 requests/s. In a Linux container limited to four CPUs the observed uncached rate at 500 offered/s was **295.0 completions/s**. The remaining 1,018 of 2,500 requests got an explicit 503. The p95 of successful requests was 27.259 ms. A successful-response percentile alone conceals this rejection rate.

![Counts by offered load](../docs/capacity.svg)

| Offered / s | Direct p95 | Uncached p95 | Warm p95 | Uncached rejection share |
| ---: | ---: | ---: | ---: | ---: |
| 50 | 28.736 ms | 26.823 ms | 0.561 ms | 0% |
| 100 | 26.921 ms | 27.246 ms | 0.644 ms | 0% |
| 250 | 28.059 ms | 26.909 ms | 0.763 ms | 0% |
| 500 | 26.764 ms | 27.259 ms | 1.104 ms | 40.72% |

The direct path alternates between two fixtures without slot limits. Uncached uses the full gateway path. Warm repeats one approved public request after priming the cache. Its 2,500 responses at the highest rate required zero upstream calls during measurement. This is a best-case reuse workload. It says nothing about typical hit rates or model throughput.

### Method and failed trial

The Go driver schedules arrivals independently of prior completions. Each row uses new servers, four excluded warm-ups and a five-second measurement window. Quotas are raised to isolate slot limits. End-to-end latency starts when the scheduled goroutine actually runs. The nearest-rank percentiles cover successful responses only. Throughput divides successes by the greater of nominal duration and wall time through the final response. The raw files include scheduler lag, drain time and a single process-wide Go heap sample. That sample includes the driver and both servers and cannot isolate gateway memory. The paths ran sequentially once per rate, so small percentile differences are inconclusive.

The [Windows trial](windows.json) failed the harness checks. At 500 offered/s on the uncached path, p95 launch lag reached 1,353.61 ms. There were 624 successes, 1,582 overload responses and 294 other failures. The harness groups transport, timeout, body and unexpected status failures together. The counts do not establish their individual causes. The direct path also slowed. Repeating with network-disabled Linux loopback reduced scheduler lag, and all responses were accounted for as successes or explicit overloads. Both datasets are retained.

The measurements used Go 1.26.12 on amd64. The benchmark used the initial routing implementation in `d09d037` before a follow-up added stricter origin cache restrictions. The fixture sets no such directives.

```sh
go run ./cmd/bench -seconds 5 > trial.json
python scripts/report.py
```

The report script reads the saved Linux file, not the new trial. To repeat in a container, compile a static Linux binary with `CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o bin/bench-linux ./cmd/bench`. Mount the binary and config in a Linux runtime, leave the working directory at the config location and run it with `--network none --cpus 4`. No database is required.

## Can a near match reuse an answer?

[Inputs](pairs.json) · [Scored cases](semantic.json) · [Evaluation script](../scripts/semantic.py)

Each of 12 independent fixtures seeds one known prompt and probes it with an exact repeat, a paraphrase and a materially different instruction. The labels describe whether the same answer should be reusable. This experiment scores intended equivalence offline without generating or grading the text of an answer.

| Policy | Hits / 36 | Paraphrases recovered / 12 | Changed intents incorrectly accepted / 12 |
| --- | ---: | ---: | ---: |
| Disabled | 0 | 0 | 0 |
| Exact | 12 | 0 | 0 |
| Cosine ≥ 0.80 | 30 | 7 | 11 |
| Cosine ≥ 0.85 | 23 | 3 | 8 |
| Cosine ≥ 0.90 | 17 | 0 | 5 |
| Cosine ≥ 0.95 | 16 | 0 | 4 |
| Cosine ≥ 0.99 | 12 | 0 | 0 |

“Convert 5 minutes to seconds” and its reverse scored 0.986537. Sorting in opposite directions scored 0.979758. Even the most conservative measured threshold recovered no additional paraphrases. That is why live traffic uses exact matches. This small, deliberately difficult fixture cannot estimate a production false-hit rate.

The optional script downloads checksum-verified tokenizer and ONNX files from a pinned revision of [all-MiniLM-L6-v2](https://huggingface.co/sentence-transformers/all-MiniLM-L6-v2), then computes attention-masked mean pooling and cosine similarity locally. Model weights stay out of Git.

```sh
python -m pip install -r scripts/requirements-eval.txt
python scripts/semantic.py
```

## Real model

[Recorded check](ollama.json) · [Reproduction](../scripts/smoke.py)

A local Qwen2.5-Coder 14B instance returned one complete non-streamed answer, an identical cache hit and a bypassed stream with two nonempty content chunks plus the terminal marker. An earlier Qwen3-VL 8B attempt with a different prompt failed the combined nonempty-content and finish-reason assertion. The initial failure did not record which condition failed. The current test includes both fields on failure. This test verifies response handling only.
