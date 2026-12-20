# Channels change index

Start with the [change guide](../PROJECT.md#change-guide) for the operator contract and its owner.
Use [the impact paths](CONTEXT.md) when a change crosses a component boundary.

| Starting point | Trace |
| --- | --- |
| New vendor, installer, changed project settings | [Client registration](CONTEXT.md#client-registration) |
| Missing, repeated or incorrectly routed notifications | [Message delivery](CONTEXT.md#message-delivery) |
| Identity, authorization, retention, protocol | [Service data](CONTEXT.md#service-data) |
| Archive, image, project rules or instructions | [Distribution](CONTEXT.md#distribution) |

When an owner or wire path moves, update the affected link and follow it from a
user symptom to the implementation and its test. Keep commands and defaults in
their [authoritative sources](../.claude/rules/project/polyagent-channels.md#context).
