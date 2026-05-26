# Naloga 1 - Flask login

Osnovna resitev iz vaj ima tipicno ranljivost: uporabnik lahko direktno odpre
`/success/martin`, brez da bi se prijavil.

Ta resitev uporablja Flask `session`. Po pravilnem loginu shrani username v
session, route `/success/<name>` pa preveri, da se URL ujema s prijavljenim
uporabnikom.

Zagon:

```bash
python3 -m pip install flask
python3 app.py
```

Odpri:

```text
http://127.0.0.1:1235/login
```

Testni podatki:

```text
martin : martin00
student : student00
```

