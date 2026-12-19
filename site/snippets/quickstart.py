import asyncio
from aws_ssm_bridge import SessionManager


async def main() -> None:
    manager = await SessionManager.new()
    result = await manager.run_command("i-0123456789abcdef0", "uname -a")
    if result.success:
        print(result.output.decode(errors="replace"), end="")
    else:
        raise SystemExit(
            f"{result.outcome}, exit={result.exit_code}, cleanup={result.cleanup_error}"
        )


asyncio.run(main())
