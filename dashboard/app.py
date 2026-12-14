
import json

from pathlib import Path
from http.server import BaseHTTPRequestHandler
from http.server import ThreadingHTTPServer
from urllib.parse import urlsplit

from history import build_history_report
from experiment import build_experiment_report
from report import build_report


STATIC = Path(__file__).resolve().parent / "static"

HOST = "127.0.0.1"
PORT = 8765


class DashboardHandler(BaseHTTPRequestHandler):

    def send_content(self, content, content_type):

        self.send_response(200)

        self.send_header(
            "Content-Type", content_type
        )

        self.send_header(
            "Content-Length", str(len(content))
        )

        self.send_header(
            "Cache-Control", "no-store"
        )

        self.end_headers()
        self.wfile.write(content)


    def do_GET(self):

        path = urlsplit(self.path).path

        # API аналитического отчёта
        if path == "/api/report":

            try:

                report = build_report()

                content = json.dumps(
                    report,
                    ensure_ascii=False
                ).encode("utf-8")

                self.send_content(
                    content,
                    "application/json; charset=utf-8"
                )

            except Exception as error:

                self.log_error(
                    "Report error: %s", error
                )

                self.send_error(
                    500,
                    "Report generation failed"
                )

            return

        # Additional analytical endpoints

        api_routes = {
            "/api/history": build_history_report,
            "/api/experiment": build_experiment_report
            
        }

        if path in api_routes:

            try:
                payload = api_routes[path]()

                content = json.dumps(
                    payload,
                    ensure_ascii=False
                ).encode("utf-8")

                self.send_content(
                    content,
                    "application/json; charset=utf-8"
                )

            except FileNotFoundError:
                self.send_error(
                    503,
                    "Report is not available"
                )

            except Exception as error:
                self.log_error("%s", str(error))
                self.send_error(500)

            return


        # Разрешённые статические файлы
        routes = {
            "/": (
                "index.html",
                "text/html"
            ),
            "/styles.css": (
                "styles.css",
                "text/css"
            ),
            "/app.js": (
                "app.js",
                "application/javascript"
            ),
            "/history": ("research.html", "text/html"),
            "/experiment": ("research.html", "text/html"),
            "/research.js": ("research.js", "application/javascript"),
        }
                # Локальные шрифты
        for family in ("manrope", "inter"):
            for subset in ("latin", "cyrillic"):

                filename = (
                    f"fonts/{family}-{subset}.woff2"
                )

                routes[f"/{filename}"] = (
                    filename,
                    "font/woff2"
                )
        if path not in routes:
            self.send_error(404)
            return

        filename, content_type = routes[path]

        file_path = STATIC / filename

        if not file_path.is_file():
            self.send_error(404)
            return

        if not content_type.startswith("font/"):
            content_type += "; charset=utf-8"

        self.send_content(
            file_path.read_bytes(),
            content_type
        )


if __name__ == "__main__":

    server = ThreadingHTTPServer(
        (HOST, PORT),
        DashboardHandler
    )

    print(
        f"Dashboard: http://{HOST}:{PORT}",
        flush=True
    )

    try:
        server.serve_forever()

    except KeyboardInterrupt:
        print("\nDashboard stopped.")

    finally:
        server.server_close()
