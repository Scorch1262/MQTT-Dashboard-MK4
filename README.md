# MQTT Dashboard (MK4) – v2

![MQTT Dashboard MK4](docs/banner.png)

Lokales Web-Dashboard für MQTT-Topics im eigenen Netzwerk: **Diagramme**,
**Schalter**, **Slider** und **Anzeigen**, frei in **Gruppen** sortierbar,
dazu **virtuelle Topics** (berechnete Werte). Ein Python-Skript
(`app.py`), keine Cloud, kein Account, kein Internet nötig.

Seit **v2.0.0** im Design und mit dem Bedienkonzept des Drucker
Dashboards (MK6), inkl. desselben Build- und Release-Systems per
GitHub Actions.

![Ansicht](docs/ansicht.png)

> Für Architektur, Codestellen und Entscheidungen siehe `UEBERGABE.md`.

---

## Inhalt

- [0. Build & Release per GitHub Actions](#0-build--release-per-github-actions)
- [1. Lokal einrichten/starten](#1-lokal-einrichtenstarten)
- [2. Ansicht & Einstellungen](#2-ansicht--einstellungen)
- [3. Diagramme](#3-diagramme)
- [4. Schalter, Slider & Anzeigen](#4-schalter-slider--anzeigen)
- [5. Virtuelle Topics](#5-virtuelle-topics)
- [5a. Internet-Topics (Wetter & Strompreis)](#5a-internet-topics-wetter--strompreis)
- [6. Konfigurationsdatei & Umstieg von v1.x](#6-konfigurationsdatei--umstieg-von-v1x)
- [7. Grenzen & Hinweise](#7-grenzen--hinweise)

---

## 0. Build & Release per GitHub Actions

`.github/workflows/build-exe.yml` baut bei **jedem Push** auf `main`
automatisch eine Windows-exe und ein macOS-arm64-Binary
(`MQTTDashboard-v<Version>-windows.zip` bzw. `-macos-arm64.zip`) und
veröffentlicht sie als **GitHub Release** (benannt nach `APP_VERSION` in
`app.py`).

**Setup:**
```bash
git init && git add . && git commit -m "Initial commit"
git branch -M main
git remote add origin https://github.com/<user>/<repo>.git
git push -u origin main
```
Danach: Tab **Actions** abwarten (2–4 Min), fertige Zips unter
**Releases**. Kein manueller Tag nötig, kein zusätzliches Secret. Falls
der Release-Schritt mit `403 Resource not accessible by integration`
fehlschlägt: unter **Settings → Actions → General → Workflow
permissions** „Read and write permissions“ aktivieren.

**macOS/Gatekeeper** (Binary ist unsigniert): Finder → Rechtsklick →
„Öffnen“ → „Trotzdem öffnen“, oder `xattr -dr com.apple.quarantine MQTTDashboard`.

**Versionierung:** `APP_VERSION` in `app.py` (`MAJOR.MINOR.PATCH`) ist
die einzige Quelle der Wahrheit – PATCH = Bugfix, MINOR = neues Feature,
MAJOR = Breaking Change. Anpassen und pushen, der Rest läuft automatisch.

## 1. Lokal einrichten/starten

Benötigt **Python 3.8 oder neuer**.

```bash
python -m venv venv && venv\Scripts\activate   # Windows
pip install -r requirements.txt                # flask, paho-mqtt, pyinstaller
python app.py                                  # -> http://<IP-des-PCs>:5001
```

Beim ersten Start öffnet sich automatisch der Einstellungsbereich – dort
den MQTT-Broker eintragen. `config.json` entsteht automatisch neben
`app.py` bzw. neben der exe.

**Eigene exe bauen (optional, sonst siehe Abschnitt 0):**
```bash
pyinstaller --onefile --name MQTTDashboard --console app.py
```

paho-mqtt **1.6.x und 2.x** werden beide unterstützt.

**GL.iNet Brume 2:** Zip per `scp -O` nach `/tmp` kopieren, entpacken,
`sh MQTT-Dashboard-MK4/install.sh` – alles Weitere (Python, Autostart,
Firewall, Übernahme der v1.x-Konfiguration) erledigt der Installer.
Details: **`INSTALL-BRUME2.md`**. Sonstiges Linux: `LINUX-INSTALL.md`.
Der Ordner `vendor/` enthält Flask und paho-mqtt als reine
Python-Pakete (für Python 3.9+), damit dort kein `pip` nötig ist.

## 2. Ansicht & Einstellungen

Wie im Drucker Dashboard gibt es zwei Modi, umschaltbar über
**„⚙ Einstellungen“** oben rechts (bzw. **„← Zur Ansicht“** zurück):

- **Ansicht** (Standard): Diagramme ansehen, Schalter/Slider bedienen,
  Anzeigen ablesen. Oben rechts: Verbindungsstatus, **Zeitraum**
  (1/6/12/24/48/72 h) und **Diagramm-Spalten** (1/2/3/4). Beide Auswahlen
  merkt sich jeder Browser selbst. Gruppen lassen sich per Klick auf die
  Überschrift auf- und zuklappen. Hinzufügen/Löschen ist hier bewusst
  **nicht** möglich.
- **Einstellungen:** Broker, Gruppen, Diagramme, Schalter/Slider/
  Anzeigen und virtuelle Topics **anlegen, bearbeiten, kopieren,
  sortieren (↑/↓), einer Gruppe zuweisen und entfernen**. Unter
  „Allgemein“ zusätzlich Titel, Webserver-Port und Standard-Zeitraum –
  gesichert über den **„Speichern“**-Knopf in der Kopfzeile.

![Einstellungen](docs/einstellungen.png)

**Gruppen** sind rein organisatorisch (z. B. Räume). Ohne angelegte
Gruppe erscheint alles als flache Liste; nicht zugewiesene Einträge
stehen unter „Ohne Gruppe“. Eine gelöschte Gruppe löscht **keine**
Diagramme oder Elemente.

Die Ansicht läuft wie v1.9 auch auf alten iPads (iOS 9.3+) und auf dem
iPhone (Kacheln zweispaltig).

### Als Web-App auf iPad/iPhone

In Safari die Dashboard-Adresse öffnen, auf **Teilen** tippen und
**„Zum Home-Bildschirm“** wählen. Das Dashboard bekommt dort ein eigenes
Symbol <img src="docs/app-icon.png" width="40" align="absmiddle" alt="App-Symbol">
und als Namen den Titel aus den Einstellungen; es startet danach ohne
Safari-Leisten im Vollbild. Android/Chrome („Zum Startbildschirm
hinzufügen“) nutzt dasselbe Symbol.

> Wurde die Seite schon vor v2.4.0 auf dem Home-Bildschirm abgelegt,
> das alte Symbol entfernen und neu hinzufügen – iOS übernimmt das Symbol
> nur beim Hinzufügen.

## 3. Diagramme

Ein Diagramm kann jederzeit nachträglich bearbeitet werden:

| Einstellung | Bedeutung |
|---|---|
| Name, Gruppe | Überschrift und Gruppe in der Ansicht |
| Topics & Linienfarben | bis zu 12 Topics, je mit optionaler Bezeichnung, **eigener Einheit**, **Y-Achse** (auto/links/rechts) und frei wählbarer Farbe |
| Standard-Einheit | gilt für alle Topics ohne eigene Einheit; erscheint in Legende, Tooltip und über der Achse |
| Y-Min/Max links, Y-Min/Max rechts | feste Achsengrenzen je Achse, leer = automatisch |
| Höhe | Klein / Mittel / Groß |
| Linienart | Linie oder **Stufen** (ideal für Schaltzustände 0/1) |
| Zeitraum | wie Ansicht, oder fest 1/6/12/24/48/72 h für dieses Diagramm |
| Fläche füllen | halbtransparente Fläche unter den Linien |

**Unterschiedliche Einheiten in einem Diagramm:** Jedes Topic kann eine
eigene Einheit haben, z. B. Temperatur in °C und Luftfeuchte in % oder
Leistung in W und Strompreis in ct/kWh. Bei Achse „auto“ kommen alle
Topics mit derselben Einheit wie das erste Topic an die linke Y-Achse,
Topics mit anderer Einheit an eine **zweite Y-Achse rechts** mit eigener
Skala. Die Einheiten stehen über den Achsen (bei zwei Achsen in der Farbe
des jeweils ersten Topics). Die Zuordnung lässt sich je Topic fest auf
„links“ oder „rechts“ stellen.

Im Dialog werden alle empfangenen Zahlen-Topics mit aktuellem Wert
gelistet – antippen fügt sie hinzu (Filterfeld oberhalb). In der Ansicht
zeigt die Legende den aktuellen Wert jedes Topics; Maus oder Finger auf
dem Diagramm zeigt Zeitpunkt und Werte.

Die Diagramme werden vom Dashboard selbst gezeichnet – **kein CDN/
Internet** mehr nötig (v1.9 lud Chart.js und Socket.IO aus dem Netz).

## 4. Schalter, Slider & Anzeigen

| Typ | Funktion | Felder |
|---|---|---|
| **Schalter** | Antippen schaltet zwischen AN und AUS | Payload AN/AUS (z. B. `ON`/`OFF` oder `1`/`0`) |
| **Slider** | sendet einen Zahlenwert | Minimum, Maximum, Schritt |
| **Anzeige** | zeigt den aktuellen Wert | Nachkommastellen, optional „Wert für aktiv“ (färbt die Kachel) |

Für alle: Bezeichnung, Symbol (Lampe, Steckdose, Heizung, Waschmaschine,
Solaranlage, …), Gruppe, Einheit. Schalter und Slider haben zusätzlich
ein optionales **Befehls-Topic** (z. B. Tasmota: Status
`stat/…/POWER`, Befehl `cmnd/…/POWER`) und die Option **Retain**.

Unten links auf jeder Kachel steht, woher der letzte Wert kam:
`● eigen` (von diesem Dashboard gesendet), `○ extern`, `◆ virtuell`.

## 5. Virtuelle Topics

Berechnen einen Wert aus bis zu acht Topics (Variablen `a`–`h` in der
Reihenfolge der Quell-Topics), z. B. `b - a` oder `(a + b) / 2`. Erlaubt
sind `+ - * / // % **`, Vergleiche, `x if bedingung else y` sowie
`abs min max round pow sqrt log log10 exp floor ceil sin cos tan pi`.
„Testen“ im Dialog rechnet sofort mit den aktuellen Werten. Virtuelle
Topics stehen danach wie normale Topics für Diagramme und Anzeigen zur
Verfügung.

## 5a. Internet-Topics (Wetter & Strompreis)

Virtuelle Topics, deren Werte aus dem Internet kommen – einzustellen
unter **Einstellungen → Internet-Topics**. Kein Konto und kein
API-Schlüssel nötig; das Gerät (PC bzw. Brume 2) braucht Internet.

| Quelle | Werte | Abruf |
|---|---|---|
| **Wetter** – [Open-Meteo](https://open-meteo.com/) | Temperatur, gefühlte Temperatur, Luftfeuchte, Windgeschwindigkeit, Sonneneinstrahlung (Globalstrahlung in W/m²) am gewählten Ort | alle 5–60 min (einstellbar) |
| **Strompreis** – EPEX Day-Ahead über [Energy-Charts / Fraunhofer ISE](https://www.energy-charts.info/), Ersatz für DE-LU/AT: aWATTar | aktueller Preis, heute Minimum/Maximum/Mittel, Endpreis | stündlich, aktueller Preis wird jede Minute fortgeschrieben (15-min-Raster) |

- **Ort:** Name oder PLZ eingeben, „Ort suchen“, Treffer antippen.
- **Sonneneinstrahlung:** Globalstrahlung (GHI) auf eine waagerechte
  Fläche in W/m², gemittelt über die letzten 15 min bzw. die letzte
  Stunde (je nach Wettermodell am Ort) – gut z. B. zum Vergleich mit der
  PV-Leistung. Nachts 0.
- **Strompreis:** Gebotszone wählen (DE-LU, AT, CH, NL, …), Einheit
  ct/kWh oder €/MWh. Börsenpreise sind netto, ohne Netzentgelte, Steuern
  und Abgaben. Der **Endpreis** rechnet `(Börsenpreis + Aufschlag) × (1 + MwSt)`
  in ct/kWh – Aufschlag und MwSt sind einstellbar.
- **Topic-Struktur:** Jedes Topic setzt sich aus dem **Basis-Topic**
  (Standard `dashboard/internet`) und einem frei änderbaren
  **Unter-Topic** je Wert zusammen, z. B. `dashboard/internet/wetter/temperatur`
  oder `dashboard/internet/strompreis/aktuell`. Die Vorschau zeigt das
  vollständige Topic.
- **Ins MQTT-System senden:** Mit „Werte an den MQTT-Broker senden“
  (optional mit Retain) werden die Werte unter diesen Topics
  veröffentlicht – bei jeder Änderung, sonst spätestens alle 10 min.
  Andere Geräte (Ablaufplaner, Home Assistant, Tasmota-Regeln …) können
  sie dann abonnieren.
- In Diagrammen, Anzeigen und virtuellen Topics stehen die Werte wie
  normale Topics zur Auswahl (markiert mit „◆ Internet“).

Datenlizenzen: Open-Meteo CC BY 4.0; Strompreise DE-LU von
Bundesnetzagentur | SMARD.de (CC BY 4.0), andere Zonen nur für private
bzw. interne Nutzung.

## 6. Konfigurationsdatei & Umstieg von v1.x

Alles liegt menschenlesbar in **`config.json`** neben der exe bzw.
`app.py` (Beispiel: `config.example.json`). Die Datei kann auch von
Hand bearbeitet werden (Programm vorher beenden).

**Sichern & Wiederherstellen:** In den Einstellungen unter
**„Konfiguration sichern & wiederherstellen“**:

- **Herunterladen** speichert die komplette Konfiguration als
  `mqtt-dashboard-mk4-config_<Datum>.json`. Das Broker-Passwort ist nur
  enthalten, wenn das Häkchen gesetzt ist.
- **Hochladen** übernimmt eine solche Datei (auch eine
  `mqtt_dashboard_config.json` aus v1.x). Vorher erscheint eine Vorschau
  mit Titel, Broker, Anzahl der Einträge und ggf. Hinweisen zum Bestätigen.
  Jeder Eintrag wird wie beim Anlegen geprüft, fehlerhafte werden
  übersprungen. Die bisherige Konfiguration wird automatisch als
  `config.json.vor-import-<Zeit>` gesichert (die letzten 5 bleiben).
  Fehlt das Broker-Passwort in der Datei, bleibt das gespeicherte erhalten
  (gleicher Broker und Benutzer). Ein geänderter Webserver-Port gilt nach
  einem Neustart.

**Umstieg von v1.9:** neue exe in denselben Ordner wie die alte legen
und starten. Ist noch keine `config.json` vorhanden, wird
`mqtt_dashboard_config.json` automatisch übernommen (Broker, Gruppen,
Diagramme samt Linienfarben, Schalter, Slider, Anzeigen, virtuelle
Topics). Die alte Datei bleibt unverändert. Der Port bleibt **5001**.

## 7. Grenzen & Hinweise

- Messwerte werden wie in v1.9 **nur im Arbeitsspeicher** gehalten –
  nach einem Neustart beginnen die Diagramme leer. Gespeichert werden
  volle 72 h je Topic: die letzte Stunde mit jedem Wert (max. 1/s),
  ältere Werte als Minimum/Maximum je 15 s (bis 12 h) bzw. je 60 s
  (bis 72 h) – Spitzen bleiben also sichtbar.
- Es wird `#` abonniert, also alle Topics des Brokers.
- Internet-Topics brauchen eine Internetverbindung; ohne Verbindung
  bleiben die letzten Werte bis zu ca. 3 Abrufintervalle stehen.
- Kein TLS zum Broker (wie v1.9).
- Ein geänderter Webserver-Port gilt erst nach einem Neustart.
- Keine Anmeldung am Dashboard – nur im vertrauenswürdigen LAN betreiben.
