# Ziel

Hier entsteht eine Anwendung um den aktuellen Status eines Lotus Eletre per MQTT zu veröffentlichen (und später vielleicht über MQTT Befehle an das Auto zu senden).

# Ich will mitmachen...

Sehr gern! Ich hab aktuell auch noch keinen Plan, was die nächsten Schritte sind. Daher ist es am besten wenn du [einen Issue aufmachst](https://github.com/zivillian/lotus2mqtt/issues/new) und sagst was du vorhast, kannst, willst, brauchst...

# Status

Es gibt eine Kommandozeilenanwendung die die aktuellen Werte auslesen und per MQTT veröffentlichen kann.

Im ersten Schritt muss die Konfigurationsdatei mit `lotus2mqtt configure` erstellt werden. Dafür am besten einen zusätzlichen Account anlegen und das Auto für diesen Account freigeben. Anschließend kann die Anwendung mit `lotus2mqtt run` oder einfach `lotus2mqtt` gestartet werden. Damit sollten die aktuellen Werte im MQTT zu sehen sein.

Die Werte (SOC, Range, Odometer und LimitSoc) können in [evcc](https://github.com/evcc-io/evcc/) mit der folgenden Konfiguration eingebunden werden:

```yaml
vehicles:
- name: lotus
  type: custom
  title: Lotus Eletre
  capacity: 112
  phases: 3
  soc:
    source: mqtt
    topic: lotus/<vin>/additionalVehicleStatus/electricVehicleStatus/chargeLevel
    timeout: 1m
  range:
    source: mqtt
    topic: lotus/<vin>/additionalVehicleStatus/electricVehicleStatus/distanceToEmptyOnBatteryOnly
    timeout: 1m
  odometer:
    source: mqtt
    topic: lotus/<vin>/additionalVehicleStatus/maintenanceStatus/odometer
    timeout: 1m
  limitsoc:
    source: mqtt
    topic: lotus/<vin>/soc/soc
    timeout: 1m
    scale: 0.1
```

### TODO

- [ ] Token Refresh
- [ ] `latest` tag auf docker

## Docker

Es gibt einen Docker Container. Die config muss vorher mit `lotus2mqtt configure` erstellt werden:

```bash
docker run -d --restart=unless-stopped -v ./lotus2mqtt.yml:/config/lotus2mqtt.yml zivillian/lotus2mqtt:main
```


## Remote commands (fork)

Commands are sent over MQTT (retained messages are ignored):

| Topic | Payload |
| --- | --- |
| `lotus/<vin>/cmd/climate` | `OFF`, `ON` (22 °C) or a temperature 16-28 |
| `lotus/<vin>/cmd/seat_heat_driver` | `0`-`3` |
| `lotus/<vin>/cmd/seat_heat_passenger` | `0`-`3` |
| `lotus/<vin>/cmd/steering_wheel_heat` | `ON` / `OFF` |
| `lotus/<vin>/cmd/charge_limit` | `50`-`100` (percent) |
| `lotus/<vin>/cmd/charging` | `START` / `STOP` |
| `lotus/<vin>/cmd/battery_preheat` | `ON` (the car stops by itself and ignores a remote stop) |
| `lotus/<vin>/cmd/flash` | `ON` |
| `lotus/<vin>/cmd/horn` | `ON` |
| `lotus/<vin>/cmd/lock` | `LOCK` / `UNLOCK`; only with `--allow-access` |
| `lotus/<vin>/cmd/windows` | `OPEN` / `CLOSE`; only with `--allow-access` |
| `lotus/<vin>/cmd/trunk` | `OPEN`; only with `--allow-access`. Works only while the car is locked, and the car ignores a remote close |
| `lotus/<vin>/cmd/raw` | full JSON body for `PUT remote-control/vehicle/telematics/<vin>`; only when started with `--experimental`, because it can send any command |

The cloud's answer is published to `lotus/<vin>/cmd_result`. A successful answer only means the
request was accepted. The status topics are published again 20, 50 and 90 seconds after a command,
so these fields under `additionalVehicleStatus/climateStatus` show whether the car acted:

| Field | Meaning |
| --- | --- |
| `preClimateActive` | `true` while the remote climate runs |
| `drvHeatSts`, `passHeatingSts` | seat heating level, `0` is off |
| `steerWhlHeatingSts` | `1` on, `2` off |

Remote climate functions need Lotus Connect Prestige.

Safety: a remote command also reaches a car that is being driven. Before every command the engine
state is read, and nothing is sent unless it is `engine_off`; the answer then carries code `in_use`.
`engineStatus` stays `engine_off` while the remote climate runs, so follow-up commands still work.

Commands are sent one at a time, 15 seconds apart. A car that was asleep can lose the command that
woke it up: when the status still shows the old state after 90 seconds, the command is sent once
more and the answer carries `"again": true`. Only climate, seat and steering wheel heating are sent
again; the other commands never go out twice by themselves.

Lock, windows and trunk are off unless the program is started with `--allow-access`, because anyone who
can publish to the MQTT broker can then open the car.

Start commands run with `operationScheduling.duration` 240. The unit is 10 seconds: on an Eletre 36
ran for about 6 minutes and 90 for about 15, so 240 is the 40 minutes the Lotus app offers.

Tested on a Lotus Eletre: climate, seat heating and steering wheel heating work. The steering wheel
takes the command of the shared ECARX SDK, `RCE_2` with `rce.heat` = `steering_wheel` and no
`rce.level`; with a level added the cloud accepts it and the car does nothing.

Charge limit, charging, battery preheating, flash, horn, lock, windows and trunk use the requests from
[Nucu1973/ha-lotus2mqtt-addon](https://github.com/Nucu1973/ha-lotus2mqtt-addon) (AGPL-3.0). They were tested on
an Eletre by [Nucu1973](https://github.com/Nucu1973/lotus-eletre-home-assistant#commands) and, for charging
start/stop, by [nxt67](https://github.com/nxt67/ha-lotus2mqtt-addon). On the car of this fork flash, horn, lock
and unlock work; the others are not tested there yet.

Also in this fork: a failed poll no longer stops the program, an expired access token is renewed,
and "Current vehicle is not in use" is answered by selecting the vehicle again.
