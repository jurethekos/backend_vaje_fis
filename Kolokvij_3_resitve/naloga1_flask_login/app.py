from __future__ import annotations

from flask import Flask, redirect, render_template, request, session, url_for
from werkzeug.security import check_password_hash, generate_password_hash


app = Flask(__name__)
app.secret_key = "replace-this-with-a-random-secret"

USERS = {
    "martin": generate_password_hash("martin00"),
    "student": generate_password_hash("student00"),
}


@app.route("/login", methods=["GET", "POST"])
def login():
    if request.method == "GET":
        return render_template("login.html")

    username = request.form.get("username", "")
    password = request.form.get("password", "")
    stored_hash = USERS.get(username)

    if stored_hash is not None and check_password_hash(stored_hash, password):
        session.clear()
        session["username"] = username
        return redirect(url_for("success", name=username))

    session.clear()
    return redirect(url_for("failure"))


@app.route("/success/<name>", methods=["GET"])
def success(name: str):
    if session.get("username") != name:
        return redirect(url_for("failure"))
    return f"Dobrodosli, {name}"


@app.route("/failure", methods=["GET"])
def failure():
    return "Napacni username ali password", 401


@app.route("/logout", methods=["GET"])
def logout():
    session.clear()
    return redirect(url_for("login"))


if __name__ == "__main__":
    app.run(host="127.0.0.1", port=1235, debug=True, use_reloader=False)
