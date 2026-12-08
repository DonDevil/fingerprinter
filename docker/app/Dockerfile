# syntax=docker/dockerfile:1.7
# Fingerprinter application image (V2 encoder + P10 matcher + the V1 worker), one image for every role.
#
#   docker build -f docker/app/Dockerfile --build-context contracts=../crawler2/contracts -t localhost/fingerprinter-app:dev .
#
# Why this shape (read docs/docker.md for the long version):
#  * Ubuntu 24.04 + the system ffmpeg 7:6.1.1-3ubuntu5 + Python 3.12.3 + the CUDA-13.0 torch wheel + the pinned model files are the
#    components of runtime profile `rt-1` (docs/v2-encoder.md sec. 3).  Every host of one deployment must run the SAME image: an encoder
#    whose runtime differs from the recorded profile refuses work (exit 78).  The image therefore ships the CUDA build of torch even for CPU
#    hosts (it runs on CPU too); a CPU-only torch would be a different runtime and need its own profile.
#  * The model is baked in (3 files, hashed into rt-1).  The encoder loads it with local_files_only=True: no network at run time.
#  * Python dependencies are exactly requirements-p9.lock (minus test tooling); antipiracy-contracts comes from crawler2's checkout through
#    the named build context `contracts` (it is a different repository).
FROM docker.io/library/ubuntu:24.04@sha256:168a88cc61bdd95c8f871e3903d4e0a525e340c2b28a70dadd6d1503ecc7c391 AS base
ENV DEBIAN_FRONTEND=noninteractive LANG=C.UTF-8
ARG FFMPEG_VERSION=7:6.1.1-3ubuntu5
RUN apt-get update \
 && apt-get install -y --no-install-recommends python3.12 python3.12-venv ca-certificates "ffmpeg=${FFMPEG_VERSION}" \
 && rm -rf /var/lib/apt/lists/*

# ---------------------------------------------------------------------------------------------------------------------------- build
FROM base AS build
ENV PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1
RUN python3.12 -m venv /opt/venv
ENV PATH=/opt/venv/bin:$PATH
WORKDIR /src
COPY requirements-p9.lock ./
# test tooling and the contracts line are not runtime dependencies; torch/nvidia/triton come from the CUDA 13.0 index of the lock
ARG TORCH_INDEX_URL=https://download.pytorch.org/whl/cu130
RUN grep -v -E '^(pytest|pytest-cov|coverage|iniconfig|pluggy|antipiracy-contracts)(=|\s)' requirements-p9.lock > /tmp/runtime.lock \
 && pip install --extra-index-url "${TORCH_INDEX_URL}" -r /tmp/runtime.lock
COPY --from=contracts . /src/contracts/
RUN pip install --no-deps /src/contracts

# the model: the three files the recorded profile hashes, at the pinned revision, into the cache location runtime.py reads ($HOME/.cache/huggingface/hub)
ARG MODEL_ID=facebook/dinov2-base
ARG MODEL_REVISION=f9e44c814b77203eaa57a6bdbbd535f21ede1415
RUN HF_HUB_CACHE=/opt/hf-home/.cache/huggingface/hub python - <<PY
from huggingface_hub import snapshot_download
snapshot_download("${MODEL_ID}", revision="${MODEL_REVISION}", allow_patterns=["config.json", "model.safetensors", "preprocessor_config.json"])
PY

# ---------------------------------------------------------------------------------------------------------------------------- runtime
FROM base AS runtime
ARG APP_UID=10001
ARG GIT_REVISION=unknown
LABEL org.opencontainers.image.title="fingerprinter-app" \
      org.opencontainers.image.revision="${GIT_REVISION}" \
      org.opencontainers.image.description="Anti-piracy fingerprinter: V2 encoder, P10 matcher, V1 worker" \
      antipiracy.runtime-profile="rt-1"
RUN groupadd --gid "${APP_UID}" fingerprinter \
 && useradd --no-log-init --uid "${APP_UID}" --gid fingerprinter --home-dir /home/fingerprinter --shell /usr/sbin/nologin fingerprinter \
 && install -d -o fingerprinter -g fingerprinter /app /var/lib/fingerprinter/scratch /home/fingerprinter

COPY --from=build /opt/venv /opt/venv
# the model cache lives under the service user's HOME because runtime.py hashes ~/.cache/huggingface/hub
COPY --from=build --chown=fingerprinter:fingerprinter /opt/hf-home/.cache /home/fingerprinter/.cache
COPY --chown=fingerprinter:fingerprinter fingerprinter/ /app/fingerprinter/
COPY --chown=fingerprinter:fingerprinter acquisition/ /app/acquisition/
COPY --chown=fingerprinter:fingerprinter embedding/ /app/embedding/
COPY --chown=fingerprinter:fingerprinter matching/ /app/matching/
COPY --chown=fingerprinter:fingerprinter target/ /app/target/
COPY --chown=fingerprinter:fingerprinter work_queue/ /app/work_queue/
COPY --chown=fingerprinter:fingerprinter integration/ /app/integration/
COPY --chown=fingerprinter:fingerprinter worker/ /app/worker/
COPY --chown=fingerprinter:fingerprinter benchmarks/p10-index/results/tune-eval.json /app/benchmarks/p10-index/results/tune-eval.json
COPY --chown=root:root docker/app/fpctl.py /usr/local/bin/fpctl
RUN chmod 0555 /usr/local/bin/fpctl

ARG GIT_REVISION=unknown
ENV PATH=/opt/venv/bin:$PATH \
    HOME=/home/fingerprinter \
    PYTHONPATH=/app \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    HF_HUB_OFFLINE=1 \
    FP_IMAGE_REVISION=${GIT_REVISION} \
    FINGERPRINTER_SCRATCH_DIR=/var/lib/fingerprinter/scratch \
    FP_STATE_DIR=/tmp/fp-state \
    FP_STATUS_PORT=9121 \
    FP_METRICS_PORT=9130

WORKDIR /app
USER fingerprinter
EXPOSE 9121
# one JSON line of application status; `docker inspect` keeps the last outputs (what the Control Center host agent reads)
HEALTHCHECK --interval=30s --timeout=20s --start-period=120s --retries=3 CMD ["fpctl", "healthcheck"]
STOPSIGNAL SIGTERM
ENTRYPOINT ["fpctl"]
CMD ["run"]
