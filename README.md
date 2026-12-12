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
| `lotus/<vin>/cmd/steering_wheel_heat` | `ON` / `OFF` |
| `lotus/<vin>/cmd/seat_heat_driver` | `0`-`3` |
| `lotus/<vin>/cmd/seat_heat_passenger` | `0`-`3` |
| `lotus/<vin>/cmd/climate` | `OFF`, `ON` (22 °C) or a temperature 16-28; runs 40 minutes (seat heating too) |
| `lotus/<vin>/cmd/raw` | full JSON body for `PUT remote-control/vehicle/telematics/<vin>` |

The cloud's answer is published to `lotus/<vin>/cmd_result`. A successful answer only means the
request was accepted; check `climateStatus/preClimateActive`, `drvHeatSts` and `passHeatingSts`
on the next polls to see whether the car acted. Tested on a Lotus Eletre: climate and seat heating
work; the steering wheel command (`rce.heat` = `steering_wheel`) is accepted but does nothing yet. Remote climate functions need
Lotus Connect Prestige.

Also in this fork: a failed poll no longer stops the program, an expired access token is renewed,
and "Current vehicle is not in use" is answered by selecting the vehicle again.
