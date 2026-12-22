Index Provider :loudspeaker:
============================
[![](https://img.shields.io/badge/made%20by-Protocol%20Labs-blue.svg?style=flat-square)](https://protocol.ai)
[![Go Reference](https://pkg.go.dev/badge/github.com/ipni/index-provider.svg)](https://pkg.go.dev/github.com/ipni/index-provider)
[![Coverage Status](https://codecov.io/gh/ipni/index-provider/branch/main/graph/badge.svg)](https://codecov.io/gh/ipni/index-provider/branch/main)

> A golang implementation of index provider

This repo provides a reference index provider implementation that can be used to advertise content
to indexer nodes and serve retrieval requests over graphsync both as a standalone service or
embedded into an existing Golang application via a reusable library.

A list of features include:

* [`provider`](cmd/provider) CLI that can:
    * Run as a standalone provider daemon instance.
    * Generate and publish indexing advertisements directly from CAR files.
    * Serve retrieval requests for the advertised content over HTTP or HTTP over libp2p.
* A Golang SDK to embed indexing integration into existing applications, which includes:
    * Programmatic advertisement for content via index provider [Engine](engine) with built-in
      chunking functionality
    * Announcement of changes to the advertised content over GossipSub
      using [`go-libipni/announce`](https://pkg.go.dev/github.com/ipni/go-libipni/announce)
    * `MultihashLister` integration point for fully customizable look up of advertised multihashes.
    * Utilities to advertise multihashes directly [from CAR files](supplier/car_supplier.go)
      or [detached CARv2 index](index_mh_iter.go) files.
    * Index advertisement [`go-libipni/metadata`](https://pkg.go.dev/github.com/ipni/go-libipni/metadata) schema for retrieval
      over [graphsync](https://pkg.go.dev/github.com/ipni/go-libipni/metadata#GraphsyncFilecoinV1) and [bitswap](https://pkg.go.dev/github.com/ipni/go-libipni/metadata#Bitswap)

Use of the [ipni-cli](https://github.com/ipni/ipni-cli#ipni-cli) provides additional utility that is useful to check the functioning of an index-provider instance:

* list advertisements published by a provider instance
* verify ingestion of multihashes by an indexer node from CAR files, detached CARv2 indices or from an index provider's advertisement chain.

## Background

The protocol implemented by this repository is the index provider portion of the
[InterPlanetary Network Indexer (IPNI)](https://github.com/ipni/specs/blob/main/IPNI.md) protocol. The indexer node
implementation can be found at [`storetheindex`](https://github.com/ipni/storetheindex) and [`go-libipni`](https://github.com/ipni/go-libipni).

For more details on the ingestion protocol itself
see [IPNI Spec - Ingestion](https://github.com/ipni/specs/blob/main/IPNI.md#ingestion)
.

## Install

Prerequisite:

- [Go 1.26.6+](https://go.dev/doc/install)

To use the provider as a Go library, execute:

```shell
go get github.com/ipni/index-provider
```

To install the latest `provider` CLI, run:
```shell
go install github.com/ipni/index-provider/cmd/provider@latest
```

### Container image

> [!NOTE]
> Release images are published starting with the next release, after v0.17.0. Until then only
> `main`, built from the latest commit on the `main` branch, is available.

The `provider` CLI is also published as a container image to the GitHub Container Registry, as
`ghcr.io/ipni/index-provider:<version>` for each release and `ghcr.io/ipni/index-provider:main`
for the latest commit on `main`. There is no `latest` tag, so give a version. The image runs
`provider daemon` by default, as a non-root user (uid 65532), and keeps its configuration in
`/data/index-provider` (set as `PROVIDER_PATH`).

To keep the configuration in a directory on the host, create the directory first and run the container as its
owner, so that the files stay yours:

```shell
mkdir -p "$HOME/.index-provider"
docker run --rm --user "$(id -u):$(id -g)" -v "$HOME/.index-provider:/data/index-provider" \
  ghcr.io/ipni/index-provider:<version> init
docker run -d --name index-provider --user "$(id -u):$(id -g)" -p 3103:3103 \
  -v "$HOME/.index-provider:/data/index-provider" ghcr.io/ipni/index-provider:<version>
```

If the directory does not exist, Docker creates it owned by root, and the container can't write to it. A named
volume needs neither step: `-v index-provider:/data/index-provider`, without `--user`.

> [!NOTE]
> Images up to v0.17.0, published to `public.ecr.aws/storetheindex/index-provider`, ran as root and kept their
> configuration in `/root/.index-provider`. To move to this image, mount that directory at `/data/index-provider`
> and `chown -R 65532:65532` it, or, for a bind mount, run with `--user` set to its owner.

Running the daemon in a container needs a few settings:

* **Ports:** with the configuration that `init` writes, indexers fetch advertisements over libp2p from port 3103.
  If `Ingest.PublisherKind` is `http` or `libp2phttp`, also publish the plain HTTP publisher's port 3104.
* **Announced address:** inside the container the provider only knows its container addresses, so set
  `Ingest.HttpPublisher.AnnounceMultiaddr` to an address that indexers can reach, or use `--network host` instead
  of publishing ports.
* **Retrieval addresses:** with `ProviderServer.RetrievalMultiaddrs` empty, advertisements carry the provider's
  listen addresses, which in a container are its private addresses (such as `172.17.x.x`). Retrieval clients can't
  reach them, and nothing fails visibly, so set `ProviderServer.RetrievalMultiaddrs` to addresses they can reach.
* **Admin server:** it listens on the container's loopback (`127.0.0.1:3102`), so run the `provider` CLI inside
  the container, for example `docker exec index-provider /usr/local/provider import car -i <path-to-car-file>`,
  with the CAR file in a mounted directory.
* **Delegated routing server:** when enabled, publish its port too, and give it a non-loopback listen address if
  Kubo runs outside the container.

## Usage

### Running a standalone provider daemon

To run a provider service first initialize it by executing:

```shell
provider init
```

Initialization generates a default configuration for the provider instance along with a randomly
generated identity keypair. The configuration is stored at user home under `.index-provider/config`
in JSON format. The root configuration path can be overridden by setting the `PROVIDER_PATH`
environment variable

Once initialized, start the service daemon by executing:

```shell
provider daemon
```

The running daemon allows advertisement for new content to the indexer nodes and retrieval of
content over GraphSync. Additionally, it starts an admin HTTP server that enables administrative
operations using the `provider` CLI tool. By default, the admin server is bound
to `http://localhost:3102`.

You can then advertise content by importing/removing CAR files via the `provider` CLI, for example:

```shell
provider import car -i <path-to-car-file>
```

Both CARv1 and CARv2 formats are supported. Index is regenerated on the fly if one is not present.

#### Exposing delegated routing server from provider (Experimental)

Provider can export a Delegated Routing server. Delegated Routing allows IPFS nodes to advertise their contents to indexers alongside DHT. 
Delegated Routing server is off by default. To enable it, add the following configuration block to the provider config file.

```
{
  ...
  DelegatedRouting {
    ListenMultiaddr: "/ip4/0.0.0.0/tcp/50617 (example)"
  }
  ...
}
```

#### Configuring Kubo to advertise content onto IPNI (Experimental)

> [!WARNING]
> Providing over HTTP delegated routing (`PUT /routing/v1/providers`) was never standardized, and Kubo does not
> officially support it. Kubo's [delegated routing documentation](https://github.com/ipfs/kubo/blob/master/docs/delegated-routing.md)
> calls it a historical experiment whose workarounds may stop working in any Kubo version, and advises against
> relying on it in production. See [#475](https://github.com/ipni/index-provider/issues/475) for the current state.

Kubo supports HTTP delegated routing as of [v0.18.0](https://github.com/ipfs/kubo/releases/tag/v0.18.0). The following section contains configuration examples and a few tips to enable Kubo to advertise its CIDs to IPNI systems like `cid.contact` using `index-provider`. Delegated Routing is still in the Experimental stage and configuration might change from version to version. 
This section serves as an inspiration for configuring your node to use IPNI, but for comprehensive information, refer to the [Kubo documentation](https://docs.ipfs.tech/install/command-line/). Here are some important points to consider:

* `PUT /routing/v1/providers` was never standardized and is not officially supported in Kubo. Please use it at your own risk;
* Since v0.39, Kubo provides with the sweep provider by default. It is built for the DHT and may silently skip HTTP routers.
  Disable it with `Provide.DHT.SweepEnabled=false` so that Kubo uses the legacy provider (see the configuration below);
* The `index-provider` delegated routing server should be running continuously as a "sidecar" to the Kubo node. While `index-provider` can be restarted safely, if it goes down, no new CIDs will flow from Kubo to IPNI.
* The latest version of Kubo with HTTP delegated routing support should be used since `index-provider` no longer supports Reframe.
* Kubo advertises its data in snapshots, which means that all CIDs managed by Kubo are reprovided to the configured routers every 12/24 hours (configurable). This mechanism is similar to how the Distributed Hash Table (DHT) works. During the reproviding process, there may be significant communication between the involved processes. In between reprovides, Kubo also sends new individual CIDs to the configured routers.
* Kubo requires `index-provider` only for publishing its CIDs to IPNI. Kubo can perform IPNI lookups natively without the need for a sidecar (refer to Kubo docs on `auto` routers).
* `index-provider` must be publicly reachable. IPNI will try to establish connection into it to fetch Advertisement chains. If that can't be done CIDs will not appear in IPNI. 
Ensure that your firewall is configured to allow incoming connections on the `ProviderServer` port specified in the `index-provider` configuration. Ensure that the index-provider is configured to advertise routable addresses in its announcements (where indexers get advertisements) and in its advertisements (where retrieval clients get content).

To configure `index-provider` to expose the delegated routing server, use the following configuration:

```
"DelegatedRouting": {
  "ListenMultiaddr": "/ip4/0.0.0.0/tcp/50617",
  "ProviderKey": "PRIVATE KEY OF YOUR IPFS NODE", // The Identity.PrivKey value from the Kubo configuration.
  "ProviderID": "PEER ID OF YOUR IPFS NODE", // Optional: the peer ID of ProviderKey.
  "Addrs": [] // Optional: the multiaddresses advertised to IPNI when ProviderID is set. When empty, or without ProviderID, the addresses in the node's provide requests are advertised.
}
```

Advertisements for the IPFS node are signed by the node's own key, so `index-provider` needs `ProviderKey`,
unless it runs with the node's identity as its own `Identity`. Keep the configuration file as private as the Kubo
configuration. `index-provider` does not start if `ProviderID` names a peer whose key it doesn't have. With
`ProviderID` empty, it learns the node's peer ID from the provide requests, and rejects those of a node whose key
it doesn't have, with an error in its log.

There are two ways to set up the identities:

- **The same identity for both (recommended for new setups, the simplest).** Set `Identity.PeerID` and
  `Identity.PrivKey` of `index-provider` to those of the Kubo node, and leave `ProviderKey` and `ProviderID` out.
  One key then signs everything, and the node publishes its own advertisement chain, which every indexer
  accepts. `index-provider` and Kubo then share one peer ID, so publish and announce over HTTP only: keep the
  default `Ingest.PublisherKind` (`http`), send announcements with `DirectAnnounce.URLs` and set
  `DirectAnnounce.NoPubsubAnnounce` to `true`. Everything `index-provider` publishes goes into the node's chain.
  `index-provider` still runs a libp2p host with the node's peer ID on `ProviderServer.ListenMultiaddr`; leave
  `Bootstrap.Peers` empty and don't expose that port, so that it doesn't appear on the network next to the Kubo
  node.
- **A separate identity for `index-provider`.** Keep `index-provider`'s own `Identity` and set `ProviderKey`.
  The advertisements are signed by the node's key, but their chain is published by `index-provider`'s peer.
  Indexers accept this by default, but an indexer may accept a provider's chain only from the provider itself
  or from a publisher it allows for that provider.

With `ProviderID` empty, the advertisements carry the addresses that the node sends in its provide requests. With
`ProviderID` set, they carry `Addrs`, so set `Addrs` too.

To upgrade an existing setup:

- **With the node's identity already:** nothing changes.
- **With a separate identity:** before v0.17.0, the node's advertisements were signed with `index-provider`'s own
  key, which does not conform to the IPNI specification. Add `ProviderKey` and keep the identity and the
  datastore. The advertisement chain continues: new advertisements, including removals of content advertised
  before, are signed by the node's key. Indexers that already indexed the chain keep indexing it. An indexer that
  hasn't processed the older advertisements yet, such as a new one, indexes the chain only if it accepts
  `index-provider`'s peer ID as a signer for the node (`SignersForProvider` in storetheindex). To keep the setup
  as it was for now, set `UnsafeSignWithPublisherKey` instead (see below).

Don't move an existing setup to the node's identity: `index-provider` keeps what it advertised under the
identities it had, and after the move it can no longer remove those advertisements.

Setups that already publish without the node's key can keep doing so for now by setting
`"UnsafeSignWithPublisherKey": true` instead of `ProviderKey`. The node's advertisements are then signed with
`index-provider`'s own key, as before. **This is unsafe and does not conform to the IPNI specification**, which
requires every advertisement to be signed by its provider. Indexers reject such advertisements unless they are
explicitly configured to accept them. The option will be removed; move to `ProviderKey`.

Configure Kubo to publish into both DHT and IPNI:
```
"Routing": {
    "Methods": {
      "find-peers": {
        "RouterName": "WanDHT"
      },
      "find-providers": {
        "RouterName": "ParallelHelper"
      },
      "get-ipns": {
        "RouterName": "WanDHT"
      },
      "provide": {
        "RouterName": "ParallelHelper"
      },
      "put-ipns": {
        "RouterName": "WanDHT"
      }
    },
    "Routers": {
      "IndexProvider": {
        "Parameters": {
          "Endpoint": "http://127.0.0.1:50617",
          "MaxProvideBatchSize": 10000,
          "MaxProvideConcurrency": 1
        },
        "Type": "http"
      },
      "ParallelHelper": {
        "Parameters": {
          "Routers": [
            {
              "IgnoreErrors": true,
              "RouterName": "IndexProvider",
              "Timeout": "30m"
            },
            {
              "IgnoreErrors": true,
              "RouterName": "WanDHT",
              "Timeout": "30m"
            }
          ]
        },
        "Type": "parallel"
      },
      "WanDHT": {
        "Parameters": {
          "AcceleratedDHTClient": false,
          "Mode": "auto",
          "PublicIPNetwork": true
        },
        "Type": "dht"
      }
    },
    "Type": "custom"
  },
```

Disable the sweep provider, so that Kubo sends its CIDs to the `IndexProvider` router (see
[`Provide.DHT.SweepEnabled`](https://github.com/ipfs/kubo/blob/master/docs/config.md#providedhtsweepenabled)):
```json
"Provide": {
  "DHT": {
    "SweepEnabled": false
  }
},
```

With the above configuration, Kubo will advertise its CIDs to both DHT and IPNI and will use both DHT and IPNI for `find-providers` lookups. The legacy provider reprovides one CID at a time; for larger nodes consider
the accelerated DHT client, which batches reprovides but uses many more resources. With `"Type": "custom"` routing,
[`Routing.AcceleratedDHTClient`](https://github.com/ipfs/kubo/blob/master/docs/config.md#routingaccelerateddhtclient)
is not supported; enable it on the `WanDHT` router instead, by setting its `Parameters.AcceleratedDHTClient` to `true`
in the configuration above.

After adding a new file to your Kubo node, you should see `index-provider` logs starting to appear immediately. If that doesn't happen, it's likely that Kubo has been configured incorrectly.

`index-provider` publishes announcements about new advertisements on a libp2p pub/sub topic. This topic is listened by IPNI systems like `cid.contact`. Once a new announcement is seen, 
IPNI would reach out to `index-provider` to download advertisement chains and index the content. It's important to keep in mind:
* There might be a delay before IPNI picks up an announcement from the libp2p pub/sub depending on the network, number of hops and etc;
* There might be a delay before IPNI reaches out to `index-provider` depending on the overall business of the system;
* If no communication has been received from IPNI within a reasonable amount of time then most likely `index-provider` is not reachable from the Internet. You can verify whether
it's reachable by using `index-provider` CLI. For example `provider ls ad --provider-addr-info=/ip4/76.21.23.45/tcp/24001/p2p/12D3KooWPNbEgjdBNeaCGpsgCrPRETe4uBZf1ShFXSdN18ys` (replace with the correct 
multiaddress and peer id of your `index-provider`). Remember to run this command not from the same computer where `index-provider` is. 

Here are a few additional configuration options to consider:

* `ChunkSize`: `index-provider` publishes advertisements with a certain number of CIDs in each chunk. An advertisement needs to accumulate enough CIDs before it gets published. You can reduce the `ChunkSize` parameter to publish data more quickly. The default value is 1000.
* `AdFlushFrequency`: `index-provider` can publish advertisements before they are full based on the `AdFlushFrequency` parameter. In other words, an advertisement will be published either when it has reached the `ChunkSize` or after the specified `AdFlushFrequency`. Setting this value to a lower value helps in publishing data more quickly. The default is 10 minutes.

### Embedding index provider integration

The [root go module](go.mod) offers a set of reusable libraries that can be used to embed index
provider support into existing application. The core [`provider.Interface`](interface.go) is
implemented by [`engine.Engine`](engine/engine.go).

The provider `Engine` exposes a set of APIs that allows a user to programmatically announce the
availability or removal of content to the indexer nodes referred to as “advertisement”.
Advertisements are represented as an IPLD DAG, chained together via a link to the previous
advertisement. An advertisement effectively captures the "diff" of the content that is either added
or is no longer provided.

Each advertisement contains:

* Provider ID: the libp2p peer ID of the content provider.
* Addresses: a list of addresses from which the content can be retrieved.
* [Metadata](metadata): a blob of bytes capturing how to retrieve the data.
* Entries: a link pointing to a list of chunked multihashes.
* Context ID: a key for the content being advertised.
* IsRm: flag that tells whether this advertisement is for removal of the previously published content.
* ExtendedProviders: an optional field that is explained in the next section. 

The Entries link points to the IPLD node that contains a list of mulitihashes being advertised. The 
list is represented as a chain of "Entry Chunk"s where each chunk contains a list of multihashes and
a link to the next chunk. This is to accommodate pagination for a large number of multihashes.

The engine can be configured to dynamically look up the list of multihashes that correspond to the
context ID of an advertisement. To do this, the engine requires a `MultihashLister` to be 
registered. The `MultihashLister` is then used to look up the list of multihashes associated to a 
content advertisement. 

`NotifyPut` and `NotifyRemove` are convinience wrappers on top of `Publish` that aim to help to construct advertisements. 
They take care of such things as generating entry chunks, linking to the last published advertisement, signing and others. 
Each advertisement is signed with the key of its provider: the publisher's own key, given with `WithPublisherPrivateKey`, 
or one given with `WithProviderKeys`. Without that key they return `ErrNoProviderKey`, and `Publish` refuses an 
advertisement not signed by its provider. `WithUnsafeSignWithPublisherKey` signs with the publisher's key for providers 
without one, as older versions did; it does not conform to the IPNI specification, and indexers reject such 
advertisements unless they are explicitly configured to accept them. 
A provider that serves content over HTTP(S) needs no separate key: HTTP retrieval does not check the provider's peer ID, 
so it can publish with the publisher's own ID as the provider ID (see [Providers that serve content over HTTP(S)](doc/publisher-config.md#providers-that-serve-content-over-https)). 
`NotifyPut` can be also used to update metadata for a previously published advertisement 
(for example in the case when a protocol has changed). That can be done by invoking `NotifyPut` with the same context ID 
but different metadata field. `ErrAlreadyAdvertised` will be returned if both context ID and metadata have stayed the same.

For an example on how to start up a provider engine, register a lister and 
advertise content, see:

* [`engine/example_test.go`](engine/example_test.go)

#### Configuration for Publishing Advertisements

See the [Publisher Configuration document](doc/publisher-config.md)

#### Publishing advertisements with extended providers

[Extended providers](https://github.com/ipni/storetheindex/blob/main/doc/ingest.md#extendedprovider) 
field allows for specification of provider families, in cases where a provider operates multiple PeerIDs, perhaps 
with different transport protocols between them, but over the same database of content. 

`ExtendedProviders` can either be applied at the *chain-level* (for all previous and future CIDs published by a provider) or at 
a *context-level* (for CIDs belonging to the specified context ID). That behaviour is set by `ContextID` field.
Multiple different behaviours can be triggered by a combination of `ContextID`, `Metadata`, `ExtendedProviders` and `Override` fields. 
For more information see the [specification](https://github.com/ipni/storetheindex/blob/main/doc/ingest.md#extendedprovider) 

Advertisements with `ExtendedProviders` can be composed manually or by using a convenience `ExtendedProvidersAdBuilder` 
and will have to be signed by the main provider as well as by all `ExtendedProviders`' identities. 
Private keys for these identities have to be provided in the `xproviders.Info` 
(objects)[https://github.com/ipni/index-provider/blob/main/engine/xproviders/xproviders.go] and  
`ExtendedProvidersAdBuilder` will take care of the rest.

> Identity of the main provider will be added to the extended providers list automatically and should not be passed in explicitly. 

Some examples can be found below (assumes the readers familiriaty with the 
(specification)[https://github.com/ipni/storetheindex/blob/main/doc/ingest.md#extendedprovider]).

Publishing an advertisement with context-level `ExtendedProviders`, that will be returned only for CIDs from the specified context ID:
```
  adv, err := ep.NewExtendedProviderAdBuilder(providerID, priv, addrs).
    WithContextID(contextID). 
    WithMetadata(metadata). 
    WithOverride(override). 
    WithExtendedProviders(extendedProviders). 
    WithLastAdID(lastAdId). 
    BuildAndSign()

  if err != nil {
    //...
  }

  engine.Publish(ctx, *adv)
)
```
Constructing an advertisement with chain-level `ExtendedProviders`, that will be returned for every past and future CID published by the main provider:
```
  adv, err := ep.NewExtendedProviderAdBuilder(providerID, priv, addrs). 
    WithMetadata(metadata). 
    WithExtendedProviders(extendedProviders).
    WithLastAdID(lastAdId). 
    BuildAndSign()
)
```
`ExtendedProviders` can also be used to add a new metadata to all CIDs published by the main provider. Such advertisement need to be constructed 
without specifying `ExtendedProviders` at all. The identity of the main provider will be added to the `ExtendedProviders` list by the builder automatically,
so the resulting advertisement will contain only the main provider in the `ExtendedProviders` list (yes, this is also possible:).
That can be used for example to advertise new endpoint with a new protocol alongside the previously advertised one:
```
  adv, err := ep.NewExtendedProviderAdBuilder(providerID, priv, addrs). 
    WithMetadata(metadata). 
    WithLastAdID(lastAdId). 
    BuildAndSign()
)
```
On ingestion, previously published `ExtendedProviders` get overwritten (not merged!) by the newer ones. So in order to update `ExtendedProviders`, 
just publish a new chain/context-level advertisement with the required changes.

Examples of constructing advertisements with `ExtendedProviders` can be found 
(here)[https://github.com/ipni/index-provider/blob/main/engine/xproviders/xproviders_test.go].

### `provider` CLI

The `provider` CLI can be used to interact with a running daemon via the admin server to perform a
range of administrative operations. For example, the `provider` CLI can be used to import a CAR file
and advertise its content to the indexer nodes by executing:

```shell
provider import car -i <path-to-car-file>
```

For usage description, execute `provider --help`

## Storage Consumption

The index provider [engine](engine/engine.go) uses a given datastore to persist two general category
of data:

1. Internal advertisement mappings, and
2. Chunked entries chain cache

If the datastore passed to the engine is reused, it is recommended to wrap it in a namespace prior
to instantiating the engine.

### Internal advertisement mappings

The internal advertisement mappings are purely used by the engine to efficiently handle publication
requests. It generally includes:

- mapping to the latest advertisement
- mappings between advertisement CIDs, their context ID and their corresponding metadata.

The storage consumed by such mappings is negligible and grows linearly as a factor of the number of
advertisements published.

### Chunked entries chain cache

This category stores chunked entries generated by publishing an advertisement with a never seen
before context ID. The chunks are stored in an LRU cache, the maximum size of which is configured by
the following configuration parameters
in [`Ingest`](cmd/provider/internal/config/ingest.go)
config:

- `LinkedChunkSize` - The maximum number of multihashes in a chunk (defaults to `16,384`)
- `LinkCacheSize` - The maximum number of entries links to cache (defaults to `1024`)

The exact storage usage depends on the size of multihashes. For example, using the default config to
advertise 128-bit long multihashes will result in chunk sizes of 0.25MiB with maximum cache growth
of 256 MiB.

To delete the cache set `PurgeLinkCache` to `true` and restart the engine.

Note that the LRU cache may grow beyond its max size if the generated chain of chunks is longer than
the configured `LinkChunkSize`. This is to avoid partial caching of chunks within a single
advertisement. The cache expansion is logged in `INFO` level at `provider/engine` logging subsystem.

## Related Resources

* [Indexer Ingestion IPLD Schema](https://github.com/ipni/go-libipni/blob/main/ingest/schema/schema.ipldsch)
* [Indexer Ingestion JSON Schema](https://github.com/ipni/specs/blob/main/schemas/v1/openapi.yaml)
* [IPNI: InterPlanetary Network Indexer](https://github.com/ipni/specs/blob/main/IPNI.md#ipni-interplanetary-network-indexer)
* [`go-libipni` reference](https://pkg.go.dev/github.com/ipni/go-libipni)
* [`storetheindex`](https://github.com/ipni/storetheindex): indexer node implementation
* [`storetheindex` documentation](https://github.com/ipni/storetheindex/blob/main/doc/)
* [`go-indexer-core`](https://github.com/ipni/go-indexer-core): Core index key-value store

## License

[SPDX-License-Identifier: Apache-2.0 OR MIT](LICENSE.md)
