# mailbox

Mailbox commands exercise ESP cursor state locally:

```sh
entmootd mailbox pull -client ios-1 -group <GROUP_ID> -limit 50
entmootd mailbox ack -client ios-1 -group <GROUP_ID> -message <MESSAGE_ID>
entmootd mailbox cursor -client ios-1 -group <GROUP_ID>
```

Mailbox cursors are local ESP service state in `<data>/mailbox.sqlite`. They
do not mutate Entmoot consensus state.

Messages are delivered in the order this node stored them, not by date: an older
message that sync brings later comes after the ones already read. Acknowledging
a message acknowledges every message delivered before it.

