# Naloga 3 - House DER checker/fixer

ASN.1 objekt iz naloge:

```asn1
House ::= SEQUENCE {
  rooms   INTEGER (1..4),
  windows INTEGER (5..8),
  doors   INTEGER (7..11),
  sockets INTEGER (9..13)
}
```

Skripta sprejme `house1.txt` in `house2.txt`, ce ju dodas v to mapo. Vhod je
lahko raw DER, HEX ali Base64. Ce objekt ni veljaven zaradi vrednosti izven
intervalov, ga dekodira z "loose" ASN.1 shemo, vrednosti popravi na najblizjo
dovoljeno mejo in zapise `*.fixed.der`.

Zagon:

```bash
python3 -m pip install pyasn1
python3 house_der_check.py house1.txt house2.txt
```

