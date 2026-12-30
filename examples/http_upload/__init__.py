"""Direct upload from a browser, with an authenticated user bound to the ticket through `caller_scope`.

`uploads` holds the two server steps, `app` the HTTP binding and `index.html` the page. Your application replaces the
sessions, the allow list and, if it has a web framework, `app`.
"""

from .app import App, Request, Response, Session, cors_rule, server

__all__ = ["App", "Request", "Response", "Session", "cors_rule", "server"]
