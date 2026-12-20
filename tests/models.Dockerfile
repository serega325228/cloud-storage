# syntax=docker/dockerfile:1
FROM ghcr.io/ggml-org/llama.cpp:server@sha256:ab99642c0973d2fd4ba23b8ebfd3431b68f3008fcb2ba0273ef26958828b7131 AS server

FROM server AS embeddings
ADD --chmod=0444 --checksum=sha256:ec38e8da142596baa913124ae50550de284b6916bf59577ef2f0cb9660c2f514 https://huggingface.co/CompendiumLabs/bge-small-en-v1.5-gguf/resolve/d32f8c040ea3b516330eeb75b72bcc2d3a780ab7/bge-small-en-v1.5-q8_0.gguf /embedding.gguf
CMD ["-m", "/embedding.gguf", "--alias", "bge-small", "--embeddings", "--pooling", "cls", "-t", "4", "-np", "1", "-c", "2048", "-b", "2048", "-ub", "2048"]

FROM server AS chat
ADD --chmod=0444 --checksum=sha256:74a4da8c9fdbcd15bd1f6d01d621410d31c6fc00986f5eb687824e7b93d7a9db https://huggingface.co/Qwen/Qwen2.5-0.5B-Instruct-GGUF/resolve/9217f5db79a29953eb74d5343926648285ec7e67/qwen2.5-0.5b-instruct-q4_k_m.gguf /chat.gguf
CMD ["-m", "/chat.gguf", "--alias", "qwen", "-t", "4", "-np", "1", "-c", "8192"]
