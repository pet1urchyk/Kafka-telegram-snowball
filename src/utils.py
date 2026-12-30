import logging
import os
import shutil
from pathlib import Path

from colorama import Style
from telethon import TelegramClient

from config import Config

# Set up logging
logger = logging.getLogger(__name__)


def printC(string: str, colour: str, level: int = logging.INFO) -> None:
    """Log colored text.

    Args:
        string (str): The text to log
        colour (str): Color from colorama.Fore
        level (int, optional): Logging level. Defaults to logging.INFO.
    """
    logger.log(level, "%s%s%s", colour, string, Style.RESET_ALL)


def ensure_telegram_credentials() -> tuple[str, str]:
    """Ensure Telegram API credentials are available and persisted.

    If credentials are missing, prompt the user, write them to .env, and reload configuration
    so the rest of the application can rely on Config.* values.
    """
    api_id = Config.API_ID
    api_hash = Config.API_HASH

    if api_id and api_hash:
        return str(api_id), str(api_hash)

    logger.warning(
        "No Telegram API credentials found; prompting for details and creating .env."
    )

    api_id, api_hash = retrieve_api_details()

    os.environ["TELEGRAM_API_ID"] = str(api_id)
    os.environ["TELEGRAM_API_HASH"] = api_hash

    Config.reload_env()

    return str(Config.API_ID), str(Config.API_HASH)


async def attempt_connection_to_telegram(
    api_id: str | int | None = None,
    api_hash: str | None = None,
) -> TelegramClient:
    """Connect to Telegram API using provided credentials or by prompting the user.

    Args:
        api_id: Optional API ID. If None, credentials are retrieved interactively.
        api_hash: Optional API hash. If None, credentials are retrieved interactively.

    Returns:
        TelegramClient: A connected TelegramClient instance
    """
    if not api_id or not api_hash:
        api_id, api_hash = ensure_telegram_credentials()
    else:
        Config.API_ID = api_id
        Config.API_HASH = api_hash
        os.environ["TELEGRAM_API_ID"] = str(api_id)
        os.environ["TELEGRAM_API_HASH"] = api_hash

    api_id_value = int(api_id) if str(api_id).isdigit() else api_id

    # Create and start the client
    session_path = Path(Config.SESSION_NAME)
    session_path.parent.mkdir(parents=True, exist_ok=True)
    client = TelegramClient(Config.SESSION_NAME, api_id_value, api_hash)
    await client.start(
        code_callback=lambda: input("Enter the login code from Telegram: ").strip(),
        password=lambda: input(
            "Enter your Telegram 2FA password (input will be visible): "
        ).strip(),
    )

    logger.info("Connection to Telegram established.")
    logger.info("Please wait...")
    return client


def retrieve_api_details() -> tuple[str, str]:
    """Retrieve API details from .env file or prompt user and create .env file.

    Returns:
        tuple[str, str]: API ID and API Hash
    """
    # Check if .env file exists
    env_file_path = Path(Config.ENV_FILE)
    example_env_path = Path(Config.EXAMPLE_ENV_FILE)

    if not env_file_path.exists():
        # No .env file, check if example env exists
        if example_env_path.exists():
            logger.info("Creating .env file from %s template", example_env_path.name)
            shutil.copy2(example_env_path, env_file_path)
        else:
            # Create a basic .env file
            logger.info("Creating new .env file at %s", env_file_path)
            with env_file_path.open('w', encoding='utf-8') as f:
                f.write("""# Telegram API credentials
TELEGRAM_API_ID=
TELEGRAM_API_HASH=
TELEGRAM_SESSION_NAME=var/sessions/session_name

# Snowball sampling configuration
DEFAULT_MIN_MENTIONS=5
DEFAULT_ITERATIONS=3
DEFAULT_MAX_POSTS=none
DEFAULT_INCLUDE_FORWARDS=True
CHECKPOINT_INTERVAL=10

# Channel recommendations configuration
DEFAULT_INCLUDE_RECOMMENDATIONS=True
DEFAULT_RECOMMENDATIONS_DEPTH=2

# URL extraction configuration
DEFAULT_INCLUDE_URLS=True

# File paths and directories
RESULTS_FOLDER=var/runs
MERGED_FOLDER=var/merged
EDGE_LIST_FOLDER=var/edge_lists
EDGE_LIST_FILENAME=Edge_List.csv
MERGED_FILENAME=merged_channels.csv
API_DETAILS_FILE=var/api_values.txt
DATA_FOLDER=var/data
DATABASE_FILENAME=telegram_snowball.sqlite
NETWORK_ANALYSIS_FOLDER=var/analysis

# Debug mode
DEBUG=False
""")

    # Prompt user for API credentials
    logger.info(
        '\nPlease enter your Telegram API credentials\n'
        'These can be retrieved from https://my.telegram.org/auth\n'
    )
    api_id = input("Enter your API ID: ").strip()
    api_hash = input("Enter your API Hash: ").strip()

    # Update the .env file with the provided credentials
    update_env_file(str(env_file_path), api_id, api_hash)

    # Log the retrieval
    logger.info("API ID retrieved and saved to .env: %s", api_id)
    logger.info(
        "\nAPI ID saved: %s ¦ API Hash saved: %s...%s\n",
        api_id,
        api_hash[0:3],
        api_hash[-3:],
    )

    return api_id, api_hash


def update_env_file(env_file_path: str, api_id: str, api_hash: str) -> None:
    """Update the .env file with new API credentials.

    Args:
        env_file_path (str): Path to the .env file
        api_id (str): The API ID
        api_hash (str): The API Hash
    """
    try:
        # Read the current .env file
        with open(env_file_path, 'r', encoding='utf-8') as f:
            lines = f.readlines()

        # Update the API credentials in the file
        updated_lines = []
        for line in lines:
            if line.startswith('TELEGRAM_API_ID='):
                updated_lines.append(f'TELEGRAM_API_ID={api_id}\n')
            elif line.startswith('TELEGRAM_API_HASH='):
                updated_lines.append(f'TELEGRAM_API_HASH={api_hash}\n')
            else:
                updated_lines.append(line)

        # Write the updated content back to the file
        with open(env_file_path, 'w', encoding='utf-8') as f:
            f.writelines(updated_lines)

        logger.info("Successfully updated API credentials in .env file")
    except Exception as e:
        logger.error("Error updating .env file: %s", e)
        # In case of error, write to the file more directly
        try:
            with open(env_file_path, 'w', encoding='utf-8') as f:
                f.write(f"TELEGRAM_API_ID={api_id}\n")
                f.write(f"TELEGRAM_API_HASH={api_hash}\n")
                f.write("TELEGRAM_SESSION_NAME=var/sessions/session_name\n")
                f.write("DEFAULT_MIN_MENTIONS=5\n")
                f.write("DEFAULT_ITERATIONS=3\n")
                f.write("DEFAULT_MAX_POSTS=none\n")
                f.write("DEFAULT_INCLUDE_FORWARDS=True\n")
                f.write("CHECKPOINT_INTERVAL=10\n")
                f.write("DEFAULT_INCLUDE_RECOMMENDATIONS=True\n")
                f.write("DEFAULT_RECOMMENDATIONS_DEPTH=2\n")
                f.write("DEFAULT_INCLUDE_URLS=True\n")
                f.write("RESULTS_FOLDER=var/runs\n")
                f.write("MERGED_FOLDER=var/merged\n")
                f.write("EDGE_LIST_FOLDER=var/edge_lists\n")
                f.write("EDGE_LIST_FILENAME=Edge_List.csv\n")
                f.write("MERGED_FILENAME=merged_channels.csv\n")
                f.write("API_DETAILS_FILE=var/api_values.txt\n")
                f.write("DATA_FOLDER=var/data\n")
                f.write("DATABASE_FILENAME=telegram_snowball.sqlite\n")
                f.write("NETWORK_ANALYSIS_FOLDER=var/analysis\n")
                f.write("DEBUG=False\n")
            logger.info("Created new .env file with API credentials")
        except Exception as inner_e:
            logger.error("Failed to create .env file: %s", inner_e)
