"""在 Windows 上双击这个文件就能打开 Studio。习惯用 PyCharm 的话，也可以直接运行 studio.py。"""
import os
from pathlib import Path
import subprocess
import sys

from studio import main

if __name__ == "__main__":
    here = Path(__file__).resolve().parent
    # 先找论文项目自己的 Python 环境，之前跑通时装好的包就能接着用。
    interpreter = here.parent / ".venv" / "Scripts" / "pythonw.exe"
    if os.name == "nt" and interpreter.is_file() and Path(sys.executable).resolve() != interpreter.resolve():
        subprocess.Popen([str(interpreter), str(here / "studio.py")], cwd=here)
    else:
        main()
