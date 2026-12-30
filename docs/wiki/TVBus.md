# TVBus

(edge) Outpace can play public [TVBus](https://github.com/outpace-stream/outpace-engine/issues/877)
channels, a second peer-to-peer network next to Ace Stream. Support is **experimental and off by
default**. Many channels won't play yet; see [Limits](#limits).

Only public, unencrypted channels are supported. Accounts, access codes and partner channels are
not.

## Turn it on

```bash
OUTPACE_ENABLE_TVBUS=1 outpace serve
curl http://127.0.0.1:6878/networks
# {"networks":["ace","tvbus"]}
```

The [property](Properties) is `tvbus.enabled`. A change applies at the next start.

## Play a channel

Take the text after `tvbus://` and use it as the stream id. It is case-sensitive.

| URL | Returns |
| --- | --- |
| `/streams/tvbus/<id>` or `/streams/tvbus/<id>.ts` | Continuous MPEG-TS |
| `/streams/tvbus/<id>.m3u8` | A live HLS playlist |

For example, with the placeholder address
`tvbus://12R813tVL89596Gs7ZZzu69PJGfA1ayFy9S9nbRBXKtr5iJpZGo`:

```bash
mpv http://127.0.0.1:6878/streams/tvbus/12R813tVL89596Gs7ZZzu69PJGfA1ayFy9S9nbRBXKtr5iJpZGo.ts
```

Viewers of one channel share one download. [Status, peer counts and stopping](Playing-Streams#watching-a-streams-status)
work as they do for Ace Stream, but the peer list, piece window and live position stay empty.
The [startup buffer](Configuration#playback-and-startup-buffering) settings apply too.

The AceStream-compatible API, `outpace play`, VOD and support sources don't accept TVBus
channels.

## When a channel doesn't start

| `code` | Usual cause |
| --- | --- |
| `no_peers` | The channel is offline, or none of its peers accepted a TCP connection within 30 seconds. |
| `network` | The channel's broker couldn't be reached. |
| `unresolvable` | The address is malformed, or the channel doesn't carry MPEG-TS. |
| `internal` | The broker refused the request. The log has its result code, under the `[tvbus]` tag. |

## Limits

- **Only TCP peers are used.** Most TVBus viewers need transports that Outpace doesn't support
  yet. In testing, only a few cache servers accepted connections, so a channel without a
  reachable one doesn't play.
- **Outpace doesn't upload** to TVBus peers. The seeding settings have no effect on them.

## Network and privacy

With TVBus on, playing a channel sends a request to the broker named in its address, usually over
plain HTTP, then connects to peers that the broker and other peers name. All of them see your
public IP address, unless you use a proxy or VPN. Outpace uses a new random peer id for each
start and doesn't put your address in its messages.

Private, loopback and other special addresses are refused. With an
[outbound proxy](Outbound-Proxy) active, broker requests and peer connections go through it. The
proxy then looks up the broker's host name, so Outpace can't check which address it leads to. If
your proxy can reach private services, block those destinations on the proxy.
[Private peer mode](Private-Peer-Mode) refuses to start with TVBus on.
