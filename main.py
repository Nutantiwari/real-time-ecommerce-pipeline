import subprocess
import sys


def main():
    mode = sys.argv[1] if len(sys.argv) > 1 else "help"
    if mode == "producer":
        subprocess.run(
            [sys.executable, "-m", "uvicorn", "order_generator:app", "--reload", "--port", "8000"],
            check=True,
        )
    elif mode == "streaming":
        subprocess.run([sys.executable, "postgres_sink.py"], check=True)
    else:
        print("Usage: python main.py [producer|streaming]")


if __name__ == "__main__":
    main()

