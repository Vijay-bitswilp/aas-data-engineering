"""Populate the local cache for the pinned embedding model."""

from huggingface_hub import snapshot_download, try_to_load_from_cache

MODEL_ID = "sentence-transformers/all-MiniLM-L6-v2"
MODEL_REVISION = "c9745ed1d9f207416be6d2e6f8de32d1f16199bf"
MODEL_FILES = (
    "config.json",
    "config_sentence_transformers.json",
    "sentence_bert_config.json",
    "modules.json",
    "1_Pooling/config.json",
    "model.safetensors",
    "special_tokens_map.json",
    "tokenizer.json",
    "tokenizer_config.json",
    "vocab.txt",
)


def main():
    cached = all(
        isinstance(try_to_load_from_cache(MODEL_ID, name, revision=MODEL_REVISION), str)
        for name in MODEL_FILES
    )
    if not cached:
        snapshot_download(MODEL_ID, revision=MODEL_REVISION, allow_patterns=MODEL_FILES)
    print(f"Embedding model ready ({'cached' if cached else 'downloaded'}): {MODEL_ID}@{MODEL_REVISION}")


if __name__ == "__main__":
    main()
