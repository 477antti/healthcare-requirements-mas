"""演示用的 key 在这里填一次就行。以后想换一把，或者把它删掉，也来这里。"""
import sys
from tkinter import Tk, messagebox, simpledialog


def main():
    root = Tk()
    root.withdraw()
    try:
        if sys.platform != "win32":
            messagebox.showinfo("Requirements Studio", "Set REQUIREMENTS_STUDIO_API_KEY in the environment used to launch studio.py.")
            return

        import winreg

        value = simpledialog.askstring(
            "Requirements Studio",
            "Paste the separate demo key for this Windows account.\n"
            "Submit an empty field to remove the saved default. Cancel keeps your settings.",
            show="*", parent=root,
        )
        if value is None:
            return
        value = value.strip()
        if not value and not messagebox.askyesno("Requirements Studio", "Remove the saved Studio demo key?", parent=root):
            return
        # 这里只动 Studio 演示用的那把 key，你给其他项目配的 Google key 照旧。
        with winreg.CreateKeyEx(winreg.HKEY_CURRENT_USER, "Environment", 0, winreg.KEY_SET_VALUE) as settings:
            if value:
                winreg.SetValueEx(settings, "REQUIREMENTS_STUDIO_API_KEY", 0, winreg.REG_SZ, value)
            else:
                try:
                    winreg.DeleteValue(settings, "REQUIREMENTS_STUDIO_API_KEY")
                except FileNotFoundError:
                    pass
        messagebox.showinfo("Requirements Studio", "Saved. Close and reopen Studio for this setting to take effect.", parent=root)
    except OSError:
        messagebox.showerror("Requirements Studio", "Windows could not save the setting. You can still enter the key in Live sandbox.", parent=root)
    finally:
        root.destroy()


if __name__ == "__main__":
    main()
