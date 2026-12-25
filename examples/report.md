# Travel planning run

~~~mermaid
flowchart LR
  hotels --> hotel_research
  museums --> museum_research
  hotel_research --> lodging
  museum_research --> sightseeing
  lodging --> itinerary
  sightseeing --> itinerary
~~~

Harbor rose from $110 to $190 against a $150 budget. Garden stayed at $135.

| Scenario | Model | Actions | Calls | Preserved outputs | Tool hits | Rejected | Reported tokens | Seconds | Hotel | Latest |
|---|---|---:|---:|---|---:|---:|---:|---:|---|---|
| [baseline](baseline.json) | mock | 10 | 10 | — | 1 | 0 | n/a | 0.053909 | Garden $135 | True |
| [selective](selective.json) | mock | 8 | 8 | museum_research, sightseeing | 0 | 0 | n/a | 0.039759 | Garden $135 | True |
| [race](race.json) | mock | 8 | 8 | museum_research, sightseeing | 0 | 1 | n/a | 0.04297 | Garden $135 | True |
| [side-effects](side-effects.json) | mock | 8 | 8 | museum_research, sightseeing | 0 | 0 | n/a | 0.051031 | Garden $135 | True |

Totals include initial and replacement work. Calls include retries. Mock calls use no provider. Times include local tracing. A single run cannot predict LLM latency or output variability.
