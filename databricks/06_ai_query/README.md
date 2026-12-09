# 06 AI-assisted demand anomaly explanations

## What this stage does and why
Produce short, evidence-constrained explanations for unusual observed daily usage at airports and Penn/MSG, to help someone interpret the dashboard. This is an AI interpretation experiment, not causal inference or a replacement for calculations.

## Inputs
`gold_zone_weather`. An accessible AI endpoint: default `system.ai.gpt-oss-20b`.

## How it works
Spark determines the numerical anomaly and direction; AI converts the evidence into text with explicit caveats. Use SQL `ai_query` (not a local LLM). Docs: https://docs.databricks.com/aws/en/sql/language-manual/functions/ai_query . Previous seven observed days baseline is not weekday/season-adjusted, and missing dates can affect the comparison.

## What we tried
Compare an open prompt vs a stricter prompt on the same 16 cases; materialize each response and error. Basic checks: correct direction and explicit numerical percentage. Choose the best on these checks, tie favoring v2. Exact-string percentage matching is conservative and not a semantic factuality metric; manually document false negatives.

To fill: how the prompts evolved, and the MSG event experiment.

## What worked and what didn't
Manually inspect every selected explanation for incorrect numbers, invented causes, and misleading claims. If the selected output is not faithful, change the prompt and rerun; no fabricated results.

To fill: prompt scores, failed examples, manual review and final chosen prompt.

## Outputs (tables, counts)
`ai_inputs`, `ai_v1_raw`, `ai_v2_raw`, `ai_v1_review`, `ai_v2_review`, `ai_prompt_metrics`, `ai_selected_review`.

## How to reproduce (run order, widgets, dependencies)
Run in Databricks after stage 04. If `system.ai.gpt-oss-20b` is unavailable, replace `ai_endpoint` with the exact available chat foundation endpoint from your workspace. Free Edition limits may require a different endpoint or a smaller batch. Do not mark this requirement completed if inference fails.

Run order: `06_ai_query.py` (anomaly captions), then the MSG experiment `61_msg_reference_profiles.py` to `63_msg_ai_query.py`. 61 needs `44_msg_gold.py` from stage 04. Shared MSG settings, including the model name, are in `databricks/msg_config.py`.

To fill: the actual endpoint used.
