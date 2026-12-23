"""Local offline model adapter for the 019 service. The host chooses all paths."""
import hashlib
import os
from pathlib import Path
import sys
from secondary.contracts import canonical, digest, require, sha
import secondary

SDK = Path(secondary.__file__).resolve().parents[1]


def fingerprint(paths):
    hashes = {}
    for path in sorted(paths):
        with path.open("rb") as f:
            hashes[path.name] = hashlib.file_digest(f, "sha256").hexdigest()
    require(hashes)
    return digest(hashes)


def checked_generation(stage, prompt, limit, generate, count, record):
    import re
    from secondary.extraction import parse
    from secondary.contracts import Fault
    maximum = 2 if stage == "GROUP" else 5
    ids = {int(v) for v in re.findall(r"(?m)^\[([0-9]{1,19})\]", prompt)}
    hints = ["", "\n출력 제한을 반드시 지키세요. 최대 "+str(maximum)+"줄. 제목·목록 기호·설명 없이 각 줄은 [원문번호] 공백 한 문장. 근거가 없으면 없음.",
             "\n확실한 근거가 있는 가장 중요한 한 건만 [원문번호] 한 문장으로 쓰세요. 근거가 없으면 없음 한 단어만 쓰세요."]
    for number, hint in enumerate(hints, 1):
        text = prompt + hint
        size = count(text)
        require(size+limit <= 8192, "CONTEXT_LIMIT")
        reply = generate(text, limit)
        answer = reply["answer"]
        failure = None
        try:
            require(reply["capped"] is False, "TRUNCATED")
            parse(answer, ids, maximum)
        except Fault as error:
            failure = str(error)
        record(dict(number=number, prompt_hash=sha(text.encode()), answer_hash=sha(answer.encode()),
                    input_tokens=size, generated=reply["generated"], failure=failure))
        if failure is None:
            return reply
        if number == len(hints):
            raise Fault(failure)
        print("retry", stage, failure, flush=True)


def local_backend(lab, models, home):
    os.environ.update(HF_HUB_OFFLINE="1", TRANSFORMERS_OFFLINE="1", MODEL_ROOT=str(models),
                      GEMMA_DIR=str(models/"gemma"), GEMMA_GPU_LAYERS="27")
    sys.path.append(str(lab))
    import torch
    from transformers import AutoModel, AutoTokenizer
    from memorilla_lab.ab_decoder import GGUF, GEM, prompt_ids
    from memorilla_lab.fetch_gguf import DIGEST
    from memorilla_lab.stanford.memory import MemoryModule
    from secondary.embedding import QwenEncoder
    from secondary.memory import Memorilla
    from secondary.synthesis import Backend
    # The trusted local lab imports its own settings. No external provider is used.
    for key in ("DART_API_KEY", "HF_TOKEN", "SOL_API_KEY"):
        os.environ.pop(key, None)
    enc = models/"encoder"
    mem = models/"memory"
    print("checking local profile", flush=True)
    profile = dict(encoder=fingerprint([*enc.glob("*.safetensors"), *enc.glob("*.json")]),
                   memory=fingerprint([mem/"memory.pt", mem/"config.json"]),
                   generator=DIGEST, synthesizer=DIGEST,
                   prompts=fingerprint([GEM/"chat_template.jinja", GEM/"tokenizer.json",
                                        lab/"memorilla_lab/run.py", lab/"memorilla_lab/ab_decoder.py"]),
                   rules=fingerprint([*(SDK/"secondary").glob("*.py"), Path(__file__)]))
    torch.set_num_threads(min(8, os.cpu_count() or 1))
    print("loading encoder", flush=True)
    model = AutoModel.from_pretrained(enc, local_files_only=True, torch_dtype=torch.bfloat16).eval().to("cuda")
    encoder = QwenEncoder(AutoTokenizer.from_pretrained(enc, local_files_only=True), model, batch_size=3)
    memory = Memorilla(MemoryModule.from_pretrained(str(mem)).float().eval(), "cpu")

    class Decoder:
        instance = None

        def generate(self, prompt, limit, mem):
            if self.instance is None:
                print("loading local decoder", flush=True)
                if model.device.type == "cuda":
                    model.cpu()
                torch.cuda.empty_cache()
                self.instance = GGUF()
            return self.instance.generate(prompt, limit, mem=mem)

        def close(self):
            if self.instance is not None:
                self.instance.close()
                self.instance = None

    class Host(Backend):
        def generate(self, stage, prompt, limit, soft):
            if stage not in ("GROUP", "GEMMA"):
                return super().generate(stage, prompt, limit, soft)

            def one(text, budget):
                return super(Host, self).generate(stage, text, budget, soft)

            def record(line):
                with (home/"requests.jsonl").open("ab") as stream:
                    stream.write(canonical(dict(line, stage=stage, original_hash=sha(prompt.encode())))+b"\n")

            return checked_generation(stage, prompt, limit, one,
                                      lambda value: self.count(value, stage), record)

    # Keep document and query embeddings on the same GPU, never co-load both large models.
    decoder = Decoder()

    def encode(texts):
        if decoder.instance is None:
            return encoder.encode(texts)
        decoder.close()
        model.to("cuda")
        try:
            return encoder.encode(texts)
        finally:
            model.to("meta")
            torch.cuda.empty_cache()

    host = Host(profile, encoder, memory, decoder,
                   lambda prompt, soft: len(prompt_ids(GEM, prompt, soft, uniform=True)[0]))
    host.encode = encode
    return host
