"""网页收到需求以后，这个文件负责把它交给论文里的程序去跑，再把进度传回来。"""
import contextlib
import json
import os
from pathlib import Path
import sys
from types import SimpleNamespace


def run(payload, emit):
    import workflow_source as workflow

    workflow.ROOT = Path(payload["directory"])
    key = payload["key"]

    def answers(state):
        items = []
        # 哪道题填了，就把那条回答留下来当新来源。空着的题直接跳过。
        for question in state["outputs"]["clarify"]["questions"]:
            answer = payload["answers"].get(question["id"], "").strip()
            if answer:
                items.append({"question_id": question["id"], "question_context": question["question"], "text": answer})
        extra = payload.get("extra", "").strip()
        if extra:
            items.append({"question_id": "additional_statement", "question_context": "", "text": extra})
        if items:
            return {"answers": items, "entered_at": workflow.now(), "provenance": "manual_operator_entry_for_synthetic_development",
                    "approval_status": "not_established"}
        return None

    original_write = workflow.write_new

    def write_record(path, value):
        # 先照论文程序原来的方式把记录存好，再告诉网页这一步跑到哪儿了。
        original_write(path, value)
        name = path.name
        if name == "initial_state.json":
            emit({"event": "initial", "state": value})
        elif name.startswith("call_") and name.endswith("_request.json"):
            emit({"event": "calling", "step": value["step"], "number": int(name.split("_")[1])})
        elif name.startswith("call_") and name.endswith("_result.json"):
            emit({"event": "result", "step": value["step"], "output": value.get("parsed_output"),
                  "error": value.get("error_type", ""), "detail": value.get("validation_error", "")})
        elif name.startswith("snapshot_"):
            emit({"event": "snapshot", "state": value})
        elif name.startswith("startup_error_"):
            emit({"event": "error", "message": "Model initialization failed (" + value["error_type"] + "). Check the Gemini key and project environment."})

    # 原来要在命令行里输的需求、key 和回答，现在从网页拿。接下来还是从原来的 main 开始跑。
    workflow.input = lambda prompt: payload["statement"]
    workflow.getpass = SimpleNamespace(getpass=lambda prompt: key)
    workflow.collect_answers = answers
    workflow.write_new = write_record
    sys.argv = ["workflow_source.py"]
    if payload.get("resume"):
        sys.argv += ["--resume", payload["resume"]]
    workflow.main()


def main():
    # 这条输出留给 studio.py 收进度。平时在命令行里看到的提示，别混进来。
    channel = sys.stdout

    def emit(event):
        print(json.dumps(event, ensure_ascii=True), file=channel, flush=True)

    try:
        payload = json.load(sys.stdin)
        with open(os.devnull, "w") as quiet, contextlib.redirect_stdout(quiet), contextlib.redirect_stderr(quiet):
            run(payload, emit)
    except ModuleNotFoundError as exc:
        emit({"event": "error", "message": "Missing Python dependency: " + str(exc.name) + ". Open this app in your thesis project's Python environment."})
    except SystemExit as exc:
        emit({"event": "error", "message": str(exc)})
    except Exception as exc:
        emit({"event": "error", "message": "Workflow could not continue (" + type(exc).__name__ + "). Check your environment and saved run records."})


if __name__ == "__main__":
    main()
