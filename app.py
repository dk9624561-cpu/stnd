import os
import sys

# Change directory to script location to ensure local references work
os.chdir(os.path.dirname(os.path.abspath(__file__)))

# Run the bot
import asyncio
import sanskriti_tg_bot

if __name__ == '__main__':
    try:
        asyncio.run(sanskriti_tg_bot.main())
    except KeyboardInterrupt:
        print("\nBot stopped by user.")
