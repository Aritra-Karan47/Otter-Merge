"""Validate templates/index.html markup and inline JavaScript syntax."""

import ast
import operator
import os
import subprocess
import sys
from html.parser import HTMLParser


def _eval_int_expr(node):
    if isinstance(node, ast.Constant) and isinstance(node.value, int) and not isinstance(node.value, bool):
        return node.value
    if isinstance(node, ast.UnaryOp) and isinstance(node.op, (ast.UAdd, ast.USub)):
        val = _eval_int_expr(node.operand)
        return val if isinstance(node.op, ast.UAdd) else -val
    if isinstance(node, ast.BinOp):
        ops = {ast.Add: operator.add, ast.Sub: operator.sub, ast.Mult: operator.mul, ast.FloorDiv: operator.floordiv}
        fn = ops.get(type(node.op))
        if fn is not None:
            return fn(_eval_int_expr(node.left), _eval_int_expr(node.right))
    raise ValueError("Unsupported AST expression for UPLOAD_TTL_SECONDS")


def _read_upload_ttl(app_path, default=86400):
    try:
        with open(app_path, "r", encoding="utf-8") as f:
            tree = ast.parse(f.read(), filename=app_path)
        for node in tree.body:
            if isinstance(node, ast.Assign):
                for target in node.targets:
                    if isinstance(target, ast.Name) and target.id == "UPLOAD_TTL_SECONDS":
                        return _eval_int_expr(node.value)
    except (OSError, SyntaxError, ValueError):
        pass
    return default


class IndexParser(HTMLParser):
    def __init__(self):
        super().__init__()
        self.styles = []
        self.scripts = []
        self.links = []
        self.external_scripts = []
        self.ids = []
        self._in_style = False
        self._in_script = False
        self._buf = []

    def handle_starttag(self, tag, attrs):
        attr_map = dict(attrs)
        if "id" in attr_map:
            self.ids.append(attr_map["id"])
        if tag == "link":
            self.links.append(attr_map.get("href", ""))
        elif tag == "style":
            self._in_style = True
            self._buf = []
        elif tag == "script":
            if "src" in attr_map:
                self.external_scripts.append(attr_map["src"])
            else:
                self._in_script = True
                self._buf = []

    def handle_data(self, data):
        if self._in_style or self._in_script:
            self._buf.append(data)

    def handle_endtag(self, tag):
        if tag == "style" and self._in_style:
            self.styles.append("".join(self._buf))
            self._in_style = False
        elif tag == "script" and self._in_script:
            self.scripts.append("".join(self._buf))
            self._in_script = False


def main():
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

    from flask import Flask, render_template

    frontend_app = Flask(
        "check_frontend",
        static_folder=os.path.join(root, "static"),
        template_folder=os.path.join(root, "templates"),
    )
    upload_ttl = _read_upload_ttl(os.path.join(root, "app.py"))
    with frontend_app.test_request_context():
        pages = [
            ("index.html", render_template("index.html", upload_ttl=upload_ttl)),
            ("landing.html", render_template("landing.html")),
        ]

    for name, html in pages:
        parser = IndexParser()
        parser.feed(html)
        parser.close()

        assert parser.styles and parser.styles[0].strip(), f"Missing inline <style> in templates/{name}"
        assert parser.scripts and parser.scripts[0].strip(), f"Missing inline <script> in templates/{name}"
        assert not any("style.css" in href for href in parser.links), f"Unexpected external style.css in {name}"
        assert not any("app.js" in src for src in parser.external_scripts), f"Unexpected external app.js in {name}"
        assert len(parser.ids) == len(set(parser.ids)), f"Duplicate element IDs in {name}: {parser.ids}"

        js = "\n".join(parser.scripts)
        proc = subprocess.run(["node", "--check"], input=js, text=True, capture_output=True)
        if proc.returncode != 0:
            print(f"{name}: {proc.stderr}", file=sys.stderr)
            return proc.returncode

    print("Frontend HTML/inline JS validation passed.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
