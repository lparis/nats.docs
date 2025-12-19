# Subject Mapping and Transforms

Subject mapping and transforms is a powerful feature of the NATS server. Transformations (we will use mapping and transform interchangeably) apply to various situations when messages are generated and ingested, acting as translations and in some scenarios as filters. 

{% hint style="warning" %}
Subject mapping and transforms is an advanced topic. Before proceeding, ensure you understand fundamental NATS concepts including subject-based addressing, server configuration, clusters, accounts, leaf nodes, and streams.
{% endhint %}

**Transforms can be defined at the following levels or scopes:**

* *Cluster* -- On the root of the config file (applying to the default $G account). This transform applies to all matching messages entering the server through a client or leaf node connection into the global account. Non-matching subjects will be ignored (unchanged).
* *Account* -- On the individual account level following the same rules as server/cluster.
* *Subject* -- On subjects which are imported into an account.
* *JetStream* -- In [JetStream](#subject-mapping-and-transforms-in-streams) context:
    * On messages ingested by streams
    * On messages republished by JetStream
    * On messages copied to a stream via a source or mirror where the transform acts as a filter

**Transforms may be used for many purposes, including:**

* Translating between namespaces, for example, when mapping between accounts, but also when clusters and leaf nodes implement different semantics for the same subject. 
* Suppressing subjects, for example, temporarily for testing.
* For backward compatibility after changing the subject naming hierarchy.
* Merging subjects together.
* [Subject disambiguation and isolation on superclusters or leaf nodes](#cluster-scoped-mappings), by using different transforms in different clusters and leaf nodes.
* Testing, for example, merging a test subject temporarily into a production subject or rerouting a production subject away from a production consumer.
* [Partitioning subjects](#deterministic-subject-token-partitioning) and JetStream streams.
* [Filtering](#subject-mapping-and-transforms-in-streams) messages copied (sourced/mirrored) into a JetStream stream.
* [Chaos testing and sampling. For example, mappings can be weighted](#weighted-mappings), allowing for a certain percentage of messages to be rerouted, simulating loss, failure etc.
* And many more, the list is not exhaustive. Subject mappings and transforms can be used to satisfy a myriad of use cases, from simple to complex.

**Priority and sequence of operations** 

* Transforms are applied as soon as a message enters the scope in which the transform was defined (cluster, account, leaf node, stream), independent of how they arrived (publish by client, passing through gateway, stream import, stream source/mirror), and before any routing or subscription interest is applied. The message will appear as if published from the transformed subject under all circumstances.

* Transforms are **not applied recursively** in the same scope. This prevents trivial loops. In the example below only the first matching rule is applied. A message published to `transform.order` is mapped to `target.order` and stops. The second rule is not evaluated for the same message.

```shell
mappings: {
	transform.order target.order
	target.order transform.order
}
```

* Transforms are **applied in sequence** as they pass through different scopes. For example:
    1. A subject is transformed when published
    2. Routed to a leaf node and transformed when received on the leaf node
    3. Imported into a stream and stored under a transformed name
    4. Republished from the stream to core NATS under a final target subject
    
Transformed when published on a hub cluster:

```
server_name: "hub"
cluster: { name: "hub" }
mappings: {
	orders.* orders.central.{{wildcard(1)}}
}
```

OR, using `>` as an alternative to `*`:

```
server_name: "hub"
cluster: { name: "hub" }
mappings: {
	orders.> orders.central.>}
}
```

Transformed when received on a leaf node server:

```
server_name: "store1"
cluster: { name: "store1" }
mappings: {
	orders.central.* orders.local.{{wildcard(1)}}
}
```

Transformed when imported into a stream on the leaf node, then republished to core NATS under the final target subject:

```
{
  "name": "orders",
  "subjects": [ "orders.local.*"],
  "subject_transform":{"src":"orders.local.*","dest":"orders.{{wildcard(1)}}"},
  "retention": "limits",
  ...
  "republish": [
    {
      "src": "orders.*",
      "dest": "orders.trace.{{wildcard(1)}}"
    }
  ],
```

**Security**

When using **config file-based account management** (not using JWT security), you can define the core NATS account level subject transforms in server configuration files. Reload the configuration to apply the transformation changes.

When using **operator JWT security** (distributed security) with the built-in resolver, you define the transforms and the import/exports in the account JWT. The transforms will take effect as soon as you push the updated account JWT to the servers.


**Testing and Debugging** 

The [`nats`](../using-nats/nats-tools/nats\_cli/) CLI provides two ways to test and debug subject mappings and transforms before adding them to a server configuration: `nats server mapping` and `nats tracing`. Use one or both methods before implementing the target transform to verify expected results.

You can test individual subject transform rules using the `nats server mapping`. This only tests mappings, it does not add them to the server.

To use the `nats server mapping` command, provide the source subject, destination subject, and a test subject:

```
nats server mapping <source> <dest> <test-subject>
```

Where:

- source: The pattern to match (can include wildcards)
- dest: The transformation destination
- test-subject: A concrete subject to test

For example, to test a mapping from foo to bar:

```
nats server mapping foo bar foo
```

The output is `bar` which confirms that a message published to foo would be transformed to bar.

If no test-subject is provided the command will operate in interactive mode:

```
nats server mapping foo bar
> Enter subjects to test, empty subject terminates.

? Subject foo
> bar

? Subject test
> Error: no matching transforms available
```

Additional examples using the `nats server mapping` command are shown below.


For NATS server v2.11.0 and later, the handling of subjects, including mappings and transforms, can be observed with the `nats trace` command. This is a diagnostic command that shows what would happen to a message without actually publishing one.

In the example below, a message is first disambiguated from `orders.device1.order1` -> `orders.hub.device1.order1` and then imported into a stream and stored under its original name.

```shell
nats trace orders.device1.order1

Tracing message route to subject orders.device1.order1

Client "NATS CLI Version development" cid:16 cluster:"hub" server:"hub" version:"2.11.0-dev"
    Mapping subject:"orders.hub.device1.order1"
--J JetStream action:"stored" stream:"orders" subject:"orders.device1.order1"
--X No active interest

Legend: Client: --C Router: --> Gateway: ==> Leafnode: ~~> JetStream: --J Error: --X

Egress Count:

  JetStream: 1
````

## Basic Mapping Examples

Below is an example server config with subject mappings. Note that these example mappings apply to the default $G account. 

```
server_name: "hub"
cluster: { name: "hub" }
mappings: {
    orders.flush  orders.central.flush 
	orders.* orders.central.{{wildcard(1)}}
}
```

Here is an example mapping using the multi-token wildcard (`>`):

```
server_name: "hub"
cluster: { name: "hub" }
mappings: {
    orders.>  orders.central.> 
}
```

NOTE: The multi-token wildcard (`>`) can be used ONCE in the source expression and must be present on the destination expression exactly once.


Below is an example mapping for accounts. This mapping applies to a specific account.

```
server_name: "hub"
cluster: { name: "hub" }

accounts {
    accountA: { 
        mappings: {
            orders.flush  orders.central.flush 
        	orders.* orders.central.{{wildcard(1)}}
        }
    }
}
```

## Prefixing a Subject

The following example demonstrates how to transform a subject by adding a prefix. In this example, we map all subjects (`>`) to a destination that prepends `baz.`, so `bar.a.b` becomes `baz.bar.a.b`.

```
nats server mapping ">"  "baz.>" bar.a.b
> baz.bar.a.b
```

## Subject Token Reordering

NATS server versions 2.8.0 and later support subject token reordering where the order of tokens in a subject can be repositioned.

Wildcard tokens may be referenced by position number in the destination mapping. The syntax is `{{wildcard(position)}}` where `{{wildcard(1)}}` references the first wildcard token, `{{wildcard(2)}}` references the second wildcard token, and so on.

{% hint style="info" %}
The older $1, $2 syntax is deprecated. Use  `{{wildcard(1)}}.{{wildcard(2)}}`.
{% endhint %}

For example, the mapping `"bar.*.*" : "baz.{{wildcard(2)}}.{{wildcard(1)}}"` transforms messages that were originally published to `bar.a.b` to `baz.b.a`. Messages arriving at the server on `bar.one.two` would be mapped to `baz.two.one`, and so forth.

```
nats server mapping "bar.*.*"  "baz.{{wildcard(2)}}.{{wildcard(1)}}" bar.a.b
> baz.b.a
```

## Dropping Subject Tokens

You can drop tokens from a subject by omitting wildcards from the destination. In this example, the first wildcard token is dropped:

```
nats server mapping "orders.*.*" "foo.{{wildcard(2)}}" orders.local.order1
> orders.order1
```

{% hint style="info" %}
This does not apply to import/export mappings between accounts, where all wildcard tokens must be used in the destination.
{% endhint %}


## Splitting Tokens

There are two ways to split tokens: on a separator and at an offset.

### Splitting on a separator

You can split a token on each occurrence of a separator string using the `split(separator)` transform function.

Examples:

* Split on '-': `nats server mapping "*" "{{split(1,-)}}" foo-bar` returns `foo.bar`.
* Split on '--': `nats server mapping "*" "{{split(1,--)}}" foo--bar` returns `foo.bar`.

### Splitting at an offset

You can split a token in two at a specific location from the start or the end of the token using the transform functions `SplitFromLeft(wildcard index, offset)` and `SplitFromRight(wildcard index, offset)`. 

Examples:

* Split the token at 4 from the left: `nats server mapping "*" "{{splitfromleft(1,4)}}" 1234567` returns `1234.567`.
* Split the token at 4 from the right: `nats server mapping "*" "{{splitfromright(1,4)}}" 1234567` returns `123.4567`.

Note that the upper camel case on all subject transform function names is optional. We used it in the introduction for readability. You can use all lowercase as done in the examples. 

## Slicing tokens

You can slice tokens into multiple parts at a specific interval from the start or the end of the token by using the mapping functions `SliceFromLeft(wildcard index, number of characters)` and `SliceFromRight(wildcard index, number of characters)`.

Examples:

* Split every 2 characters from the left: `nats server mapping "*" "{{slicefromleft(1,2)}}" 1234567` returns `12.34.56.7`.
* Split every 2 characters from the right: `nats server mapping "*" "{{slicefromright(1,2)}}" 1234567` returns `1.23.45.67`.

## Deterministic Token Partitioning

Deterministic token partitioning routes a message to one of a fixed number of destinations (partitions) based on subject tokens. The same token values always map to the same partition number (0 to N-1), making it deterministic. This enables parallel processing while preserving ordering per partition key. 

Unlike the preceding mappings, which are direct transformations (either literal or pattern substitution), deterministic partitioning is computed using a hash function. The distribution appears random, but the same token always maps to the same partition. 

With a small number of subjects, partitions may be uneven; distribution tends toward balanced as the number of subjects increases.

A conceptual example:

The subject `orders.customer1` is partitioned to `orders.customer1.0` where:

- Partition key: `customer1` (the input to the hash)
- Partition number: `0` (the output)

Each time a message with that partition key is published, it is mapped to the same partition.

### Basic Partitioning

Use the function `partition(number of partitions, wildcard positions...)` to assign a partition number (0 to N-1).

For example, to partition customer orders across 3 destinations:

```
nats server mapping "neworders.*" "neworders.{{wildcard(1)}}.{{partition(3,1)}}" neworders.customerid1
> neworders.customerid1.0
```

Messages published to `neworders.<customer id>` are mapped to `neworders.<customer id>.<0, 1, or 2>`:


| Published on          | Mapped to               |
| --------------------- | ----------------------- |
| neworders.customerid1 | neworders.customerid1.0 |
| neworders.customerid2 | neworders.customerid2.2 |
| neworders.customerid3 | neworders.customerid3.1 |
| neworders.customerid4 | neworders.customerid4.2 |
| neworders.customerid5 | neworders.customerid5.1 |
| neworders.customerid6 | neworders.customerid6.0 |


### Composite Partition Keys

You can partition on multiple tokens to create a composite key. For example, `{{partition(5,1,2)}}` hashes both wildcard tokens together:

```
nats server mapping "foo.*.*" "foo.{{wildcard(1)}}.{{wildcard(2)}}.{{partition(5,1,2)}}" foo.us.customerid
> foo.us.customerid.0
```

| Published on | Mapped to |
| ------------ | --------- |
| foo.1.a      | foo.1.a.1 |
| foo.1.b      | foo.1.b.0 |
| foo.2.b      | foo.2.b.4 |
| foo.2.a      | foo.2.a.2 |


### Parallel processing

Deterministic token partitioning enables distributing messages from a single subject, such as `neworders.*`, across multiple parallel subscribers, such as `neworders.*.0`, `neworders.*.1`, `neworders.*.2`. Each subscriber handles roughly one-third of the traffic while maintaining order for its partition keys.


### When is deterministic partitioning useful

Core NATS queue groups and JetStream durable consumers distribute messages without guaranteeing that sequential messages on the same subject go to the same subscriber. This behavior is preferred for most use cases, but can result in out-of-order processing when messages are handled by different workers at different speeds.

To guarantee ordering without partitioning, you would need to limit processing to one message at a time (that is, max acks pending = 1), which hinders scalability.

Deterministic partitioning addresses this by ensuring that all messages with the same partition key go to the same destination, allowing you to scale the number of subscribers/consumers while preserving order per key.

Common use cases for deterministic partitioning:

- Ordered processing at scale: Partition by a key (such as customer ID), then create one consumer per partition. Each consumer processes its partition in order, and multiple consumers work in parallel.
- High-throughput streams: At extreme message rates, a single stream's RAFT leader can become a bottleneck. Partitioning across multiple streams distributes the load across multiple RAFT leaders.
- Local data caching: When processing requires access to cached context or historical data, partitioning ensures related messages always go to the same worker, which can maintain a local cache.


## Weighted Mappings

Traffic can be split by percentage from one subject transform to multiple subject transforms.

### For A/B testing or canary releases

Here is an example for canary deployments, starting with version 1 of your service.

Applications would make requests of a service at `myservice.requests`. The responders doing the work of the server would subscribe to `myservice.requests.v1`. Your configuration would look like this:

```
  myservice.requests: [
    { destination: myservice.requests.v1, weight: 100% }
  ]
```

All requests to `myservice.requests` will go to version 1 of your service.

When version 2 comes along, you'll want to test it with a canary deployment. Version 2 would subscribe to `myservice.requests.v2`. Launch instances of your service.

Update the configuration file to redirect some portion of the requests made to `myservice.requests` to version 2 of your service.

For example the configuration below means 98% of the requests will be sent to version 1 and 2% to version 2.

```
    myservice.requests: [
        { destination: myservice.requests.v1, weight: 98% },
        { destination: myservice.requests.v2, weight: 2% }
    ]
```

Once you've determined Version 2 is stable you can switch 100% of the traffic over to it and you can then shut down the version 1 instance of your service.

### For traffic shaping in testing

Traffic shaping is also useful in testing. You might have a service that runs in QA that simulates failure scenarios which could receive 20% of the traffic to test the service requestor.

`myservice.requests.*: [{ destination: myservice.requests.{{wildcard(1)}}, weight: 80% }, { destination: myservice.requests.fail.{{wildcard(1)}}, weight: 20% }`

### For artificial loss (chaos testing)

Alternatively, introduce loss into your system for chaos testing by mapping a percentage of traffic to the same subject. In this drastic example, 50% of the traffic published to `foo.loss.a` would be artificially dropped by the server.

`foo.loss.>: [ { destination: foo.loss.>, weight: 50% } ]`

You can both split and introduce loss for testing. Here, 90% of requests would go to your service, 8% would go to a service simulating failure conditions, and the unaccounted for 2% would simulate message loss.

`myservice.requests: [{ destination: myservice.requests.v3, weight: 90% }, { destination: myservice.requests.v3.fail, weight: 8% }]` the remaining 2% is "lost"


## Cluster Scoped Mappings

If you are running a supercluster you can define transforms that apply only to messages being published from a specific cluster.

For example, consider a supercluster deployment comprising 3 clusters named `east` `central` and `west`. You want to map messages published on `foo` in the `east` cluster to `foo.east`, those published in the `central` cluster to `foo.central`, and those in the `west` on `foo.west`. You can do this by using the `cluster` keyword in the mapping source and destination.

```
mappings = {
        "foo":[
               {destination:"foo.west", weight: 100%, cluster: "west"},
               {destination:"foo.central", weight: 100%, cluster: "central"},
               {destination:"foo.east", weight: 100%, cluster: "east"}
        ]
}
```

This means that the application can be portable in terms of deployment and does not need to be configured with the name of the cluster it is connected to compose the subject. The application publishes to `foo` and the server will map it to the appropriate subject based on the cluster it is running in.


## Subject Mapping and Transforms In Streams

You can define subject mapping transforms as part of the stream configuration in multiple places, including:

* Stream ingress
* Stream mirror
* Stream source
* Stream republishing

Note that when used in Mirror, Sources or Republish, the subject transforms are filters with optional transformation. When used in the Stream configuration for ingress it only transforms the subjects of the matching messages and does not act as a filter.

For example, the following stream configuration example in JSON uses `subject_transform` at the top level to transform messages arriving directly on `orders.local.*`. Within the `sources` block, `subject_transforms` transforms messages being sourced from the `other_orders` stream. Lastly, the `republish` block maps messages from `orders.*` to `orders.trace.*`.

```
{
  "name": "orders",
  "subjects": [ "orders.local.*"],
  "subject_transform":{"src":"orders.local.*","dest":"orders.{{wildcard(1)}}"},
  "retention": "limits",
  ...
  "sources": [
    {
      "name": "other_orders",
      "subject_transforms": [
        {
          "src": "orders.online.*",
          "dest": "orders.{{wildcard(1)}}"
        }
      ]
    }
  ],
  "republish": [
    {
      "src": "orders.*",
      "dest": "orders.trace.{{wildcard(1)}}"
    }
  ]
    
}
```

{% hint style="info" %}
For the stream level `subject_transform` non-matching subjects will stay untouched. For `sources` and `republish` transforms the `src` expression will act as a filter. Non-matching subjects will be ignored.
{% endhint %}

![](../assets/images/stream-transform.png)
