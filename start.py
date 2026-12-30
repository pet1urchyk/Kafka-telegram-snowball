from pathlib import Path
import shutil
import subprocess
import asyncio
import sys
import logging
from colorama import Fore, Style

logger = logging.getLogger(__name__)
channel_id = sys.argv[1]
run_id = sys.argv[2]

def printC(string: str, colour: str, level: int = logging.INFO) -> None:
    """Log colored text.

    Args:
        string (str): The text to log
        colour (str): Color from colorama.Fore
        level (int, optional): Logging level. Defaults to logging.INFO.
    """
    logger.log(level, "%s%s%s", colour, string, Style.RESET_ALL)
    
async def minikube():
    proc = await asyncio.create_subprocess_exec(
        "minikube", "ip",
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE
    )
    stdout, stderr = await proc.communicate()

    if proc.returncode != 0:
        print(f"Error with minikube: {stderr.decode().strip()}")
        sys.exit(1)
    return stdout.decode().strip()

async def session_check():
    tg_session = Path("var/sessions/session_name.session")

    if not tg_session.exists():
        user_input = input("Please provide the path to your Telegram session file: ").strip()
        source_path = Path(user_input).expanduser()

        if not source_path.is_file():
            print(f"Error: File not found at '{source_path}'")
            sys.exit(1)

        tg_session.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source_path, tg_session)       
        print(f"Session file copied to {tg_session}")
    return None

def intro() -> None:
    """Display the introduction ASCII art and warning messages"""
    printC(r'''
              __________-------____                 ____-------__________
          \------____-------___--__---------__--___-------____------/
           \//////// / / / / / \   _-------_   / \ \ \ \ \ \\\\\\\\/
             \////-/-/------/_/_| /___   ___\ |_\_\------\-\-\\\\/
               --//// / /  /  //|| (O)\ /(O) ||\\  \  \ \ \\\\--
                    ---__/  // /| \_  /V\  _/ |\ \\  \__---
                         -//  / /\_ busting _/\ \  \\-
                           \_/_/ /\bad guys!/\ \_\_/
                               ----\   |   /----
                                    | -|- |
                                   /   |   \
                                   ---- \___|''', Fore.LIGHTMAGENTA_EX)
    logger.info("                     ===================================")
    logger.info("                     _TELEGRAM CHANNEL SNOWBALL SAMPLER_")
    logger.info("                     Created by Tom Jarvis + Andrij Marčuk. Use for good")
    logger.info("                     ===================================\n")

    printC(
        '-- Warning: Due to exponential growth, execution time can be extensive. \n   More than three iterations may take weeks. Apply appropriate filtering.\n'
        '-- Use a sockpuppet account for Telegram research.\n-- Note: Tool lacks content filters. Be aware of potential illegal content.',
        Fore.YELLOW)

async def run_in_pod(pod_name: str, script_path: str, *script_args: str, namespace: str = "default") -> str:
    cmd = [
        "kubectl", "exec", pod_name,
        "-n", namespace,
        "--", "python", script_path, *script_args
    ]

    proc = await asyncio.create_subprocess_exec(
        *cmd,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE
    )
    stdout, stderr = await proc.communicate()

    if proc.returncode != 0:
        print(f"Script failed: {stderr.decode().strip()}")
        sys.exit(1)

    return stdout.decode().strip()

def main():
    asyncio.run(session_check())
    asyncio.run(minikube())
    asyncio.run(run_in_pod("tg-db-sync-0", "src/seed_loader.py", channel_id, run_id))
    print("Seed injection completed successfully.")

if __name__ == "__main__":
    try:
        intro()
        main()
    except KeyboardInterrupt:
        print("Stopping...")
        sys.exit(0)
    except Exception as e:
        print(f"An error occurred: {e}")
        sys.exit(1)