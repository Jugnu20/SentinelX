"""
scripts/preload_models.py

Downloads all Hugging Face models needed by SentinelX AI services
into the shared model-cache volume so containers don't re-download on restart.

Run once:
    docker-compose run --rm init-models
  or locally:
    python scripts/preload_models.py
"""

import os
import sys
import time

# Point at the model cache (matches Docker ENV)
CACHE_DIR = os.getenv("TRANSFORMERS_CACHE", os.path.expanduser("~/.cache/huggingface"))
os.environ["TRANSFORMERS_CACHE"] = CACHE_DIR
os.environ["HF_HOME"] = CACHE_DIR

print(f"📦 Model cache directory: {CACHE_DIR}\n")

MODELS = [
    # (task,                      model_name,                            extra_kwargs)
    ("zero-shot-classification",  "facebook/bart-large-mnli",            {}),
    ("summarization",             "facebook/bart-large-cnn",             {}),
    ("token-classification",      "dslim/bert-base-NER",                 {"aggregation_strategy": "simple"}),
    ("translation_xx_to_yy",      "Helsinki-NLP/opus-mt-ROMANCE-en",     {}),
    ("question-answering",        "deepset/roberta-base-squad2",          {}),
    ("text-classification",       "hamzab/roberta-fake-news-classification", {}),
    ("zero-shot-image-classification", "openai/clip-vit-base-patch32",   {}),
]


def preload_all():
    # Import here so the script can report errors per-model
    from transformers import pipeline

    success = []
    failed  = []

    for task, model, kwargs in MODELS:
        print(f"⏳  Loading {model} ({task}) ...", flush=True)
        t0 = time.time()
        try:
            pipeline(task, model=model, **kwargs)
            elapsed = time.time() - t0
            print(f"✅  {model} loaded in {elapsed:.1f}s")
            success.append(model)
        except Exception as exc:  # noqa: BLE001
            print(f"❌  {model} failed: {exc}")
            failed.append((model, str(exc)))

    print(f"\n{'─'*60}")
    print(f"Done — {len(success)} loaded, {len(failed)} failed.")
    if failed:
        print("Failed models:")
        for m, err in failed:
            print(f"  • {m}: {err}")
        sys.exit(1)
    print("All models cached. SentinelX AI services are ready to start.")


if __name__ == "__main__":
    preload_all()
