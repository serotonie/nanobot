"""Read or confirm a TrainingPeaks MCP approval proposal."""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
from email.message import Message
from http.client import HTTPResponse
from pathlib import Path
from typing import cast
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(
        self, req: Request, fp: HTTPResponse, code: int, msg: str, headers: Message, newurl: str,
    ) -> None:
        return None


def approval_request(proposal_id: str, *, confirm: bool) -> dict[str, object]:
    if re.fullmatch(r"[0-9a-f]{32}", proposal_id) is None:
        raise ValueError("Invalid proposal ID")
    base = os.environ.get("TP_APPROVAL_URL", "").rstrip("/")
    parsed = urlsplit(base)
    if (
        parsed.scheme not in {"http", "https"} or not parsed.hostname
        or parsed.username or parsed.query or parsed.fragment
    ):
        raise ValueError("Invalid TP_APPROVAL_URL")
    token_file = os.environ.get("TP_APPROVAL_TOKEN_FILE", "")
    if not token_file:
        raise ValueError("TP_APPROVAL_TOKEN_FILE is required")
    token = Path(token_file).read_text(encoding="utf-8").strip()
    if not token:
        raise ValueError("Approval token is empty")
    request = Request(
        f"{base}/approvals/{proposal_id}",
        method="POST" if confirm else "GET",
        headers={"Authorization": f"Bearer {token}"},
    )
    with build_opener(_NoRedirect()).open(request, timeout=120) as response:
        body: object = json.load(response)
    if not isinstance(body, dict):
        raise ValueError("Approval server returned an invalid response")
    return cast(dict[str, object], body)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("proposal", "approve"))
    parser.add_argument("proposal_id")
    args = parser.parse_args()
    try:
        result = approval_request(args.proposal_id, confirm=args.action == "approve")
        print(json.dumps(result, ensure_ascii=False))
        return 1 if args.action == "approve" and result.get("status") != "completed" else 0
    except HTTPError as exc:
        print(f"Approval server returned HTTP {exc.code}.", file=sys.stderr)
    except (OSError, ValueError, URLError) as exc:
        print(f"Approval request failed ({type(exc).__name__}); check the server and its logs.", file=sys.stderr)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
