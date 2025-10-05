import os
import asyncio
import signal
import argparse
import logging
from typing import Optional, List, Set

from dotenv import load_dotenv
import discord


# -------- Logging --------
logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] %(levelname)s: %(message)s",
)
logger = logging.getLogger("slowmode_looper")


async def send_loop(
    client: discord.Client,
    channel_id: int,
    message_text: str,
    image_path: Optional[str],
    minimum_interval_seconds: int,
    stop_event: asyncio.Event,
) -> None:
    """Continuously send a message to a channel whenever allowed by slowmode.

    Uses the channel's slowmode delay to pace messages. If slowmode is 0, it
    uses a user-provided minimum interval to avoid spamming.
    """
    backoff_seconds = 10

    while not stop_event.is_set():
        try:
            # Fetch a fresh channel object to reflect any slowmode changes
            fetched_channel = await client.fetch_channel(channel_id)
            if not isinstance(fetched_channel, discord.TextChannel):
                logger.error(
                    "Channel %s is not a guild text channel; cannot send messages.",
                    channel_id,
                )
                # If it's not a proper text channel, bail out of this loop
                return

            slowmode_delay_seconds = int(fetched_channel.slowmode_delay or 0)
            delay_seconds = max(slowmode_delay_seconds, int(minimum_interval_seconds or 0))

            # Send the message (with optional image)
            if image_path:
                try:
                    with open(image_path, "rb") as fp:
                        discord_file = discord.File(fp, filename=os.path.basename(image_path))
                        await fetched_channel.send(content=message_text, file=discord_file)
                except FileNotFoundError:
                    logger.error("Image file not found at %s; sending without image.", image_path)
                    await fetched_channel.send(content=message_text)
            else:
                await fetched_channel.send(content=message_text)

            logger.info(
                "Sent message to channel %s. Slowmode=%ss; next send in %ss",
                fetched_channel.id,
                slowmode_delay_seconds,
                delay_seconds,
            )

            # Wait until next allowed window or shutdown
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=max(1, delay_seconds))
            except asyncio.TimeoutError:
                # Timeout means it's time to send again
                continue

        except discord.Forbidden as e:
            # Missing permissions to send in this channel
            logger.error(
                "Forbidden sending to channel %s (missing permissions). Error: %s", channel_id, e
            )
            # Give up on this channel to avoid tight loops
            return
        except discord.HTTPException as e:
            # Transient HTTP or rate limit; back off and retry
            logger.warning(
                "HTTPException sending to channel %s (status=%s). Backing off %ss. Error: %s",
                channel_id,
                getattr(e, "status", "?"),
                backoff_seconds,
                e,
            )
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=backoff_seconds)
            except asyncio.TimeoutError:
                continue
        except Exception as e:  # noqa: BLE001 - log unexpected exceptions
            logger.exception("Unexpected error in send loop for channel %s: %s", channel_id, e)
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=backoff_seconds)
            except asyncio.TimeoutError:
                continue


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Send a looping message to specified Discord channel IDs, aligned to slowmode."
        )
    )

    parser.add_argument(
        "--channels",
        type=int,
        nargs="+",
        default=[
            1398121773878218902,
            1392957732117549147,
            1398627657343569920,
            1385436510735699998,
        ],
        help=(
            "Space-separated list of channel IDs. Defaults to the four provided IDs."
        ),
    )

    parser.add_argument(
        "-m",
        "--message",
        type=str,
        default="Hello! 👋",
        help="Message content to send to each channel.",
    )

    parser.add_argument(
        "-i",
        "--image",
        type=str,
        default=None,
        help=(
            "Optional path to an image file to attach (e.g., banner.png). "
            "If relative, it is resolved from the script's working directory."
        ),
    )

    parser.add_argument(
        "--min-interval",
        type=int,
        default=15,
        help=(
            "Minimum seconds between sends when slowmode is 0. Prevents spam. Default: 15"
        ),
    )

    parser.add_argument(
        "--token",
        type=str,
        default=None,
        help=(
            "Discord bot token. If not provided, the DISCORD_TOKEN environment variable is used."
        ),
    )

    return parser.parse_args()


async def main_async() -> None:
    load_dotenv()  # Load .env if present

    args = parse_args()

    # Resolve token
    token = args.token or os.getenv("DISCORD_TOKEN")
    if not token:
        raise SystemExit(
            "Discord token not provided. Use --token or set DISCORD_TOKEN environment variable."
        )

    # Validate image path if provided
    image_path: Optional[str] = None
    if args.image:
        image_path = os.path.abspath(args.image)
        if not os.path.isfile(image_path):
            logger.warning("Image path %s does not exist; proceeding without image.", image_path)
            image_path = None

    # Intents: we only need guilds to fetch channels and send
    intents = discord.Intents.none()
    intents.guilds = True

    client = discord.Client(intents=intents)

    stop_event: asyncio.Event = asyncio.Event()
    worker_tasks: Set[asyncio.Task] = set()

    @client.event
    async def on_ready() -> None:  # type: ignore[no-redef]
        logger.info("Logged in as %s (ID: %s)", client.user, getattr(client.user, "id", "?"))
        logger.info("Starting send loops for %d channels...", len(args.channels))
        for channel_id in args.channels:
            task = asyncio.create_task(
                send_loop(
                    client=client,
                    channel_id=int(channel_id),
                    message_text=args.message,
                    image_path=image_path,
                    minimum_interval_seconds=args.min_interval,
                    stop_event=stop_event,
                )
            )
            worker_tasks.add(task)

    # Graceful shutdown on SIGINT/SIGTERM
    loop = asyncio.get_running_loop()

    def _signal_handler() -> None:
        if not stop_event.is_set():
            logger.info("Shutdown signal received; stopping workers...")
            stop_event.set()

    try:
        loop.add_signal_handler(signal.SIGINT, _signal_handler)
        loop.add_signal_handler(signal.SIGTERM, _signal_handler)
    except NotImplementedError:
        # add_signal_handler may not be implemented on some platforms (e.g., Windows)
        pass

    # Start the client
    client_task = asyncio.create_task(client.start(token))

    # Wait for stop event
    await stop_event.wait()

    # Close client and wait for client task to end
    await client.close()
    try:
        await client_task
    except asyncio.CancelledError:
        pass

    # Ensure all worker tasks are finished
    if worker_tasks:
        await asyncio.gather(*worker_tasks, return_exceptions=True)

    logger.info("Exited cleanly.")


def main() -> None:
    try:
        asyncio.run(main_async())
    except KeyboardInterrupt:
        # Fallback if signals were not registered properly
        logger.info("Interrupted by user. Exiting...")


if __name__ == "__main__":
    main()
