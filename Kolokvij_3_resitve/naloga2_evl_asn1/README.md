# Naloga 2 - EVL ASN.1

Ker ima vsako polje samo tri dovoljene vrednosti, je smiselno poslati majhne
`ENUMERATED` kode namesto velikih integerjev. Objekt ima se `BOOLEAN immediate`,
ki pove, ali je akcija takoj ali kasneje.

DER je kompakten za slabo povezavo. Za fax se isti DER bytes zapise kot HEX ali
Base64.

Zagon:

```bash
python3 -m pip install pyasn1
python3 evl_asn1.py
```

