# Jarvis Plate

![Jarvis Plate](images/banner.png)

**Riconoscimento targhe per Home Assistant** — app con pannello web, whitelist, storico, notifiche, azioni automatiche e integrazione con **Frigate** e **go2rtc**.

*License plate recognition for Home Assistant — app with web panel, whitelist, history, notifications, automations and **Frigate** / **go2rtc** integration.*

> 🤖 **Progetto scritto da un'IA.** Questa app è stata sviluppata da **J.A.R.V.I.S. (OpenClaw)**, un assistente IA, in collaborazione con l'autore del repository.  
> *This project was written by AI — J.A.R.V.I.S. (OpenClaw) — in collaboration with the repository owner.*

![Panoramica](images/overview.png)

## Caratteristiche / Features

- **Formati internazionali**: preset per Paese (Italia, Francia, Germania, Austria, Svizzera, Spagna, Regno Unito, Paesi Bassi, Belgio, Portogallo, Polonia), override per camera e regex personalizzata.
- **Doppio motore OCR**: API cloud **Plate Recognizer** oppure **RapidOCR** locale (ONNX, solo CPU) con fallback automatico al cloud.
- **Integrazione Frigate**: ascolta gli eventi MQTT `frigate/events` (label veicolo), filtra per **zona** e usa lo stato di un sensore per capire ingresso/uscita.
- **Zone e trigger**: avvio scansione da sensore di occupazione, da evento Frigate o da una sequenza ordinata di zone entro una finestra di tempo.
- **Snapshot in alta qualità**: frame da **go2rtc** (es. flusso 2560×1440), da camera Home Assistant o da URL immagine.
- **Whitelist targhe** con match tollerante (fuzzy), scadenza validità e etichetta/proprietario.
- **Coda "Da confermare"**: le targhe sconosciute finiscono in una scheda con foto, targa modificabile e aggiunta rapida alla whitelist.
- **Azioni automatiche per targa**: esegue servizi Home Assistant (apertura cancello/garage, script, luci…), con finestre orarie, condizioni e cooldown.
- **Notifiche** su Telegram o su qualsiasi servizio `notify.*`, per eventi configurabili (targa nota, sconosciuta, azione eseguita/non eseguita).
- **Entità MQTT discovery**: ultima targa, targa nota, chiamate residue, targhe sconosciute del giorno, stato autorizzato, switch di apertura automatica globale e per targa.
- **Pannello sul lato sinistro** di Home Assistant, senza configurazione YAML.
- **Dati locali**: SQLite in `/data`, storico letture e snapshot.

## Screenshot

| Targhe / Plates | Camere / Cameras |
|---|---|
| ![Targhe](images/plates.png) | ![Camere](images/cameras.png) |

![Impostazioni](images/settings.png)

## Installazione / Installation

### Installazione come app di Home Assistant

1. In Home Assistant: **Impostazioni → App → App store**.
2. Menu in alto a destra **⋮ → Repositories** (Aggiungi repository).
3. Aggiungi l'URL:

   ```
   https://github.com/blakdog1978/jarvis-plate
   ```

4. Cerca **Jarvis Plate** e installala.
5. Avvia l'app e apri il pannello **Targhe** nella barra laterale.

### Configurazione iniziale

1. **Impostazioni**: inserisci il token di **Plate Recognizer** (non serve se usi solo OCR locale), **Paese targa** (per il formato), regione Plate Recognizer, soglia di confidenza, cooldown e budget giornaliero.
2. **Camere**: scegli la camera e il metodo di cattura (stream go2rtc, camera HA o URL immagine); imposta la zona e il trigger.
3. **Targhe**: aggiungi le targhe autorizzate, le azioni da eseguire e gli eventuali orari/condizioni.
4. **Notifiche**: abilita i canali desiderati (Telegram o `notify.*`).
5. **Regole**: combina sequenze di zone e regole generiche.

## Come funziona / How it works

1. Un veicolo entra nella zona configurata (sensore di occupazione, evento **Frigate** MQTT o sequenza di zone).
2. L'app cattura un frame dallo stream **go2rtc** (consigliato, alta risoluzione) o dalla camera.
3. Il frame viene letto dal motore OCR scelto:
   - `cloud` → **Plate Recognizer**;
   - `local` → **RapidOCR** integrato;
   - `hybrid` → **RapidOCR** con fallback su Plate Recognizer se la confidenza è bassa.
4. La targa viene confrontata con la whitelist (tolleranza caratteri configurabile).
5. Se riconosciuta e abilitata, esegue le azioni della targa e invia le notifiche; altrimenti finisce in **Da confermare**.

### Integrazione Frigate

- Abilita **usa eventi Frigate (MQTT)** e configura l'host MQTT.
- Gli eventi vengono filtrati per label veicolo e per zona Frigate (es. `controllo_targa`), con deduplicazione e cooldown.
- Si può usare lo stato di un'entità (es. cancello chiuso) per distinguere ingresso e uscita.
- Se non usi Frigate, basta il trigger da sensore di occupazione o la scansione manuale dal pannello.

## Opzioni app

| Opzione | Descrizione |
|---|---|
| `pr_token` | Token API Plate Recognizer (opzionale con OCR solo locale) |
| `region` | Regioni Plate Recognizer (es. `it` o `it,fr`) |
| `country` | Paese/formato targa: `it`, `fr`, `de`, `at`, `ch`, `es`, `gb`, `nl`, `be`, `pt`, `pl`, `any`, `custom` |
| `plate_regex` | Regex personalizzata quando `country=custom` (solo A-Z0-9, senza `^$`) |
| `score_min` | Confidenza minima lettura cloud |
| `cooldown_s` | Cooldown tra letture della stessa camera |
| `budget_daily` | Limite chiamate cloud al giorno |
| `retention_days` | Giorni di conservazione storico e snapshot |

Tutte le altre impostazioni si gestiscono dal pannello **Targhe**.

## Privacy

- Tutti i dati (database, configurazione, snapshot) restano in locale nella cartella `/data` dell'app.
- Nessun dato è inviato all'esterno, tranne l'immagine della targa quando viene usato il motore OCR cloud **Plate Recognizer**.
- In modalità `local` nessuna immagine lascia la rete locale.

## Supporto / ☕ Offrimi un caffè

Se questo progetto ti è utile e vuoi offrirmi un caffè, puoi farlo con PayPal (anche con carta, senza account):

[![PayPal](https://img.shields.io/badge/PayPal-Dona%20ora-00457C?style=for-the-badge&logo=paypal&logoColor=white)](https://paypal.me/griviera)

*If you find this project useful and want to buy me a coffee, you can donate via PayPal (card accepted, no account required): [paypal.me/griviera](https://paypal.me/griviera).*

## Licenza / License

[MIT](LICENSE) © 2026 blakdog1978

## Disclaimer

Progetto **originale**, non un fork. Non è affiliato né approvato da **Plate Recognizer / Platerecognizer**, **Frigate**, **Home Assistant** o **RapidOCR**; tutti i marchi appartengono ai rispettivi proprietari.

*Original project, not a fork. Not affiliated with or endorsed by Plate Recognizer, Frigate, Home Assistant or RapidOCR; all trademarks belong to their respective owners.*

## Lingua del pannello / Panel language

Il pannello web offre Italiano (predefinito), English e Deutsch.
The language selector in the panel header saves the preference in the current
browser. You can also use `?lang=it`, `?lang=en` or `?lang=de` in the panel URL.
Only the UI is translated; recognition settings, entity IDs, MQTT topics,
stored data and notification payloads are unchanged.
Translations live in `jarvis_plate/app/static/translations.json`.
