# Plan pracy magisterskiej

Stan na 2026-12-22. Praca powstaje po polsku, dlatego ten plik też jest po polsku. To plan i lista materiałów, a nie
tekst pracy: tekst i wnioski pisze autor, a cytowane źródła czyta w oryginale. Liczby pochodzą z zapisanych wyników
eksperymentów, nie z pamięci. Kolejność prac nad systemem jest w `docs/context/00-overview.md` („Next steps").

## Pytania badawcze (wersja robocza)

- **RQ1a.** Czy stan i rozliczenia pozostają zgodne z referencją offline przy awariach oraz zmianie strategii w trakcie
  działania i ile trwa odtworzenie?
- **RQ1b.** Jak przepustowość i opóźnienie decyzji zależą od liczby gospodarstw i strategii oraz który komponent
  wyznacza granicę?
- **RQ2.** Jaka część przewagi MPC nad prostymi regułami zostaje, gdy rośnie błąd prognozy, i jak zależy to od taryfy?
- **RQ3.** Czy wybór strategii zależny od warunków daje niższy koszt niż najlepsza stała strategia, po uwzględnieniu
  kosztu przełączania?

Główną osią jest RQ1. RQ3 zostaje w pracy; jeśli zabraknie czasu, najpierw zmniejsza się jego zakres. Termin złożenia:
lipiec 2027 (harmonogram w `00-overview.md`).

## Motyw przewodni: strategie w cieniu

Wiele strategii działa na tym samym strumieniu, każda na własnej wirtualnej baterii, a tylko jedna steruje prawdziwą.
Strategie można dodawać, usuwać i porównywać bez zatrzymywania systemu i bez ryzyka dla prawdziwej baterii.

Co jest ogólne, a co energetyczne (materiał do rozdziałów 4 i 8):

| Ogólny mechanizm | W tej pracy |
|---|---|
| Wspólny, uporządkowany strumień wejść | Kroki kwadransowe z `Household` |
| Model sterowanego obiektu, osobny dla każdej strategii | Wirtualna bateria |
| Funkcja oceny | Rozliczenie i rachunek |
| Jedna strategia sterująca | `Ems` i `Battery` |
| Wybór strategii w trakcie działania | Selector (RQ3) |

Warunki, przy których taka ocena jest poprawna:
1. Wejścia nie zależą od decyzji. Tu decyzje baterii nie zmieniają produkcji PV, zużycia ani ceny.
2. Skutek decyzji da się policzyć modelem. Tu jest to model baterii i taryfa.

Gdzie pierwszy warunek nie zachodzi (np. gracz na tyle duży, że wpływa na cenę), sam zapis strumienia nie wystarczy.
To ograniczenie trzeba nazwać w pracy.

## Rozdziały

Najwięcej miejsca zajmują rozdziały 4 i 7, bo tam jest wkład własny.

| Rozdział | Treść | Materiał w repo | Kiedy pisać |
|---|---|---|---|
| 1. Wstęp | Problem, cel i zakres, pytania badawcze, krótka deklaracja użycia AI | `00-overview.md` | Na końcu; pytania badawcze już są |
| 2. Podstawy przetwarzania strumieni | Czas zdarzenia i watermarki, stan, exactly-once, podejście klasyczne (Flink, Spark) a funkcje stanowe i trwali aktorzy, porównanie koncepcyjne (bez drugiej implementacji), uzasadnienie wyboru Restate | `docs/context/README.md` (References), `01-architecture.md`, ADR 0017, ADR 0018, brief §2 | **Teraz, jako pierwszy** |
| 3. Domena | Prosument z PV i magazynem, taryfy, net-billing, strategie i powiązane prace; tylko to, co potrzebne do zrozumienia eksperymentów | `12-domain-model.md` | Teraz, po rozdziale 4; część o strategiach i taryfie dynamicznej po etapach 4c i 5 |
| 4. Projekt systemu | Wymagania, podział na aktorów, porządkowanie po czasie zdarzenia, dane spóźnione i brakujące, zmiana strategii w trakcie działania | `01-architecture.md`, `02-subsystem-actors.md`, ADR 0017–0021 | **Teraz, jako drugi**; ta część systemu jest zbudowana |
| 5. Implementacja | Rdzeń domenowy, aktorzy, generator i dane rzeczywiste, strategie i prognozy, sposób weryfikacji poprawności | `02-subsystem-actors.md`, `05-deploy-and-infra.md`, `08-contracts.md`, `13-subsystem-ingest.md` | Po etapie 5 |
| 6. Metodyka eksperymentów | Scenariusze, metryki, środowisko, powtórzenia, dane i ich ograniczenia, sposób użycia AI i weryfikacji jego wyników | `11-experiments.md` (Evaluation protocol), ADR 0022 | Szkic przed pomiarami z etapu 7 |
| 7. Wyniki | Poprawność i odtwarzanie (RQ1a), skalowalność (RQ1b), porównanie strategii (RQ2), ewentualnie wybór adaptacyjny (RQ3) | `experiments/results/`, `11-experiments.md` | Po etapie 7 |
| 8. Podsumowanie | Odpowiedzi na pytania badawcze, ograniczenia, dalsze prace | `09-risks-and-tech-debt.md` | Na końcu |

Dotychczasowe przebiegi z laptopa to przebiegi walidacyjne. Nie są materiałem do rozdziału 7.

## Pierwsze kroki pisania

1. Rozdział 2, podrozdział o czasie zdarzenia, watermarkach i dozwolonym spóźnieniu. Źródła: Akidau i in. 2015,
   *Streaming Systems* rozdz. 2 i 3, dokumentacja okien Flinka.
2. Rozdział 2, tabela porównująca podejście klasyczne z trwałymi aktorami na przykładzie tego systemu: pętla sprzężenia
   zwrotnego, dodawanie strategii w trakcie działania, stan per gospodarstwo i strategia, gwarancje. Porównanie
   koncepcyjne pozwala napisać, że podejście nadaje się do problemu i w jakich granicach działa, a nie, że jest
   wydajniejsze lub lepsze.
3. Rozdział 4, od wymagań i podziału na aktorów (tabela jednego właściciela każdego faktu), potem porządkowanie po
   czasie zdarzenia.
4. Szkic rozdziału 6: jedna strona z osiami, metrykami i liczbą powtórzeń.

## Terminologia

Propozycja: przy pierwszym użyciu polski odpowiednik z terminem angielskim w nawiasie, dalej jedna forma w całej pracy.
Nazwy własne i nazwy z kodu (Virtual Object, `Household`) zostają bez tłumaczenia.

| Angielski | Propozycja |
|---|---|
| event time / processing time | czas zdarzenia / czas przetwarzania |
| watermark | watermark (bez tłumaczenia) |
| allowed lateness | dozwolone spóźnienie |
| exactly-once | dokładnie raz (exactly-once) |
| durable execution | trwałe wykonanie |
| durable stateful actor | trwały aktor stanowy |
| shadow strategy / live strategy | strategia w cieniu / strategia sterująca |
| counterfactual evaluation | ocena kontrfaktyczna |
| decision latency / release lag | opóźnienie decyzji / opóźnienie zwolnienia kroku |
| recovery time | czas odtworzenia |
| throughput | przepustowość |
| bottleneck | wąskie gardło |
| oracle | wyrocznia offline |

## Użycie AI

Podstawa: uchwała Senatu PP nr 195/2020-2024 (do przeczytania w oryginale przed napisaniem deklaracji). W pracy będą:
- krótka deklaracja we wstępie;
- podrozdział w rozdziale 6: narzędzia i wersje, do czego posłużyły, jak weryfikowano wyniki;
- załącznik ze wskazaniem modułów kodu i dokumentów powstałych z pomocą AI.

Fragmenty powstałe z pomocą AI są w pracy oznaczone.
