# AlsavoPro pool heat pump integration

Custom Home Assistant integration for pool heat pumps using the Alsavo Pro app, based on [gllmlbrt/AlsavoProHomeAssistantIntegration](https://github.com/gllmlbrt/AlsavoProHomeAssistantIntegration) and [goev/AlsavoProHomeAssistantIntegration](https://github.com/goev/AlsavoProHomeAssistantIntegration). Protocol work originates from [strandborg/AlsavoCtrl](https://github.com/strandborg/AlsavoCtrl).

## Improvements

- Thermostat activity: Off, Idle, Heating, Cooling and Defrosting.
- Reads pump data directly, so the separate compressor frequency sensor may remain disabled.
- Reconfigure the existing entry to edit connection details without deleting it.
- Retains existing entity and device identities across settings edits.

## Installation

Back up your existing `custom_components/alsavopro` folder, then replace it with this repository's `custom_components/alsavopro` folder and restart Home Assistant. Keep your existing integration entry.

For HACS, add `https://github.com/slaygirlz/test` as a custom repository with type Integration. If another repository already manages AlsavoPro, remove that HACS repository/download registration before switching; keep the Home Assistant integration entry. Back up before switching.

For a new installation, add AlsavoPro under Settings → Devices & services. Select Local or Cloud. Local connections normally use port `1194`. Use the pump serial number and password from the Alsavo Pro app.

## Edit connection details

Go to Settings → Devices & services → AlsavoPro and select **Reconfigure** from the entry's three-dot menu. Edit the name, serial number, address, port and password. A blank password retains the saved password. Saving reloads the integration. Serial changes are intended to correct the same pump, not replace it with a different device.

The form checks basic input validity, not whether the pump is reachable. Correct unreachable connection details by opening Reconfigure again.

## Activity mapping

| System running code | Thermostat activity |
|---|---|
| 1 | Idle |
| 2 | Defrosting — documented in AlsavoCtrl; not yet verified on this pump |
| 3 | Heating; Idle when compressor frequency is zero |
| 4 | Cooling; Idle when compressor frequency is zero |
| 5 or other unknown code | Activity unknown |

A reported no-water-flow alarm pauses an enabled mode: the thermostat retains
Heat, Cool or Auto and reports Idle instead of Off, even if the controller
clears its power bit. An explicit Off request through Home Assistant remains
Off once the power bit is off. A normal power-off with no flow fault also
reports Off. During an active flow alarm, a power-off via another app and a
flow-induced shutdown can be indistinguishable on the wire. On startup with
an existing flow fault and no previous state, the selected mode is treated as
paused. This reporting change never sends an automatic power-on command.

Power off without a flow interlock overrides the activity mapping. An unavailable pump does not report activity. Codes 1, 3 and 4 were observed on the user's pump; mappings may differ on other models. Auto remains a selectable mode; code 5 is not assumed to indicate actual heating or cooling.

## Show the fault inside the thermostat card

With AlsavoPro 0.1.3 or newer, the dashboard feature loads automatically.

1. Update AlsavoPro and restart Home Assistant. Refresh the dashboard in your browser.
2. Edit your existing **Pool** thermostat card. Under **Features**, select **Add feature → AlsavoPro heat pump status**, then save.

If the heat pump shuts down on a water flow fault, the card shows **Idle · Waiting for water flow** and the selected mode beneath the thermostat controls. You can remove the separate Markdown card if you added one earlier.

## Connection reliability

The integration polls every 15 seconds when updates complete normally. Local
connections reuse a single authenticated UDP session, including across polls and
explicit configuration writes. Requests have increasing sequence numbers and
unsolicited status updates are acknowledged. Normal status polls maintain the
session; no additional undocumented heartbeat is sent.

If a request fails, times out or is cancelled, the session is released and its
socket closed before retrying. The next attempt authenticates again. The socket
is also released on integration unload and Home Assistant shutdown. The vendor
cloud relay continues to use one session per transaction. Polls never write
heater settings; explicit writes wait for a matching reply.

Each UDP exchange has a five-second response timeout. Debug logs identify the
authentication challenge, authentication reply or status-query failure, and
distinguish no incoming datagrams from unmatched responses. Credentials and
raw packets are not logged.

If both attempts fail, the latest confirmed reading is retained while it is
less than 60 seconds old at the end of the poll (180 seconds while the last confirmed state is waiting for water flow). The thermostat exposes
`data_stale: true` during this grace period. With no prior reading or once
the grace period expires, the entities become unavailable and the connectivity
sensor reports disconnected. Normal polling automatically resumes after a
successful response. An unavailable state indicates that the integration has
not received fresh data; it does not establish that the heat pump itself stopped.

## Validation

Python compilation, JSON parsing and isolated behavior checks passed. The checks use framework stand-ins and do not replace testing in Home Assistant. This update has not been tested on a live pump or Home Assistant instance.

Run checks with `python3 -m unittest discover -s tests -v`.

See [INSTALL.txt](INSTALL.txt) for additional installation and rollback notes.
