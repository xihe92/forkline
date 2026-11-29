# The request map

Every request carries a map of named, typed values that its nodes read and
write. The decoder fills it from the request body; modules add their results;
the encoder builds the reply from it. A module can only touch the keys it
declares in its contract, and the plan checks the contracts against each other
before it serves a request.

> **If you know Spring:** the closest thing is the exchange's attributes
> (`ServerWebExchange.getAttributes()`), but typed and checked. Where a WebFlux
> handler receives a bound `@RequestBody` object, a Forkline decoder writes
> the object into the map and later nodes read it by key.

## Declaring a contract

`interface!` declares the keys a module reads and writes, with their types:

```rust
forkline::interface! {
    pub struct ReceiptsIo {
        optunset receipt: String,
        inout    receipts: Vec<String>,
    }
}
```

It generates the struct `ReceiptsIo<'a>`, a view of the map with one accessor
per key. The access word decides what the module may do with each key:

| Access | Generated methods | Load-time check |
| --- | --- | --- |
| `in` | `key()` returns `Option<&T>` | Written upstream on every path that reaches the node |
| `opt` | `key()` returns `Option<&T>` | None: the key may be absent |
| `out` | `set_key(value)` | None. The module must leave the key in the map: the engine fails it if it returns without it |
| `inout` | `key()`, `set_key(value)`, `key_mut()` returns `Option<&mut T>`, `key_or_default()` the same after storing `T::default()` if the key is absent | None. Like `out`, the module must leave the key in the map |
| `unset` | `unset_key()` | None; downstream nodes can't rely on the key |
| `optunset` | `key()` and `unset_key()` | As `opt`, then as `unset`: the key may be absent, and downstream nodes can't rely on it |
| `outunset` | `set_key(value)` and `unset_key()` | None; downstream nodes can't rely on the key, since it may be removed. Also the word for a key a module writes only sometimes |
| `inoutunset` | every `inout` method and `unset_key()` | None; downstream nodes can't rely on the key, since it may be removed |

The words ending in `unset` add removal to the word before it. `outunset` suits
a module that sets a key in some requests and clears a stale one in others,
such as a discount; `inoutunset` one that reads a key and then refreshes or
removes it, such as a session token. `optunset` is for a join that folds each
path's value of a key into another key: it reads the arriving path's value, then removes the key from the
result, which makes the join's change win over the paths' (see
[Values at a fork](#values-at-a-fork)).

Getters return `Option` even for `in` keys: the load-time check means a plan
can't be built where an `in` key could be missing, but a module stays correct
if it handles `None`.

Any type that is `Clone + Send + Sync + 'static` can be a value: a `String`, a
number, `bytes::Bytes`, a `Vec`, or your own struct. Keep values plain data. A
type with a `Mutex`, an atomic or an `Arc` to shared state inside can be
changed through a shared reference, without `key_mut()`: every path of a fork
then shares that one object, and the change isn't seen by the merge rules.

## Whole objects or separate fields

A decoder can split the request into separate keys, one per field, or store
the whole parsed object under one key. Both work; the order examples store the
whole object:

```rust
{{#include ../../snippets/src/lib.rs:order}}
```

Later nodes declare `in order: Order` and read `io.order()`, a reference to the
stored value, not a copy.

Separate fields work better for values that drive routing or that different
paths change: a branch can read one field, and two paths can change two
different keys without a conflict. A whole object is less code, and is best
treated as read-only input: each module writes what it produces to its own new
key (`price_cents`, `receipts`) instead of changing the object.

## Keys in a plan

Within a plan, a key is identified by its name, and has one type everywhere.
If one module writes `price: u64` and another reads `price: String`, the plan
is rejected. A node can rename its module's keys with `rename` (see
[Plans](plans.md#renaming-keys)), which is how one module can write different
keys at different nodes.

When a plan loads, Forkline turns each key name into a slot number, so reading
or writing a key at request time is an array index, not a hash lookup.

## Values at a fork

When a plan forks, each path gets its own copy of the map. Values are kept
behind shared pointers, so the copy costs one pointer per key, however large
the values are. A value is copied for real only if one path changes it in
place (with `key_mut()`), and then only for that path.

At the join, the engine merges what the paths changed, using these rules:

1. keys the join module wrote keep the join's value;
2. keys no path changed carry through from before the fork;
3. keys changed on exactly one path take that path's value;
4. keys changed on several paths are conflicts, unless every one of those
   paths holds the same value.

"The same value" covers two cases. Paths that all removed the key agree, so
the key stays removed. And paths that inherited one change hold the very same
value: when a path changes a key and then forks again, its inner paths carry
that change to an outer join, and it counts once. Two separate changes never
look the same, even with equal contents, because a path that changes a shared
value gets its own copy first.

A conflict either drops the key (`on_conflict = "drop"`) or fails the request
with a `merge_conflict` error (`on_conflict = "error"`, the default). Both are
logged and counted in `forkline_merge_conflicts_total`. To combine values that
several paths write, have the join module write the combined value and remove
the key the paths wrote, as `Receipts` does in
[Branching and forking](branching.md#joins), or give each path its own key with
`rename`.

## Memory for a large request

A request's data is held once, however many nodes read it:

- the listener reads the body into one reference-counted buffer, and the
  engine releases it as soon as the decode node returns (a decoder that keeps
  a slice of the body in the map keeps the buffer alive with it);
- the decoded value is stored once; every node that reads it gets a reference;
- a fork copies one pointer per key, not the values;
- a value is copied only when a node changes it (`key_mut()`) while another
  holder still has it: on a fork path, the path's first change copies it.
  Before the first fork, the map is its only holder and the change is made in
  place;
- the encode node builds the reply in one new buffer.

A 1 MB JSON body decoded into a struct therefore costs the parsed struct
(often one to three times the JSON's size), plus the reply. Treat large
values as read-only and write results to new keys, and nothing large is
copied. Memory grows with requests in flight, so size
[admission control](../server/admission.md#choosing-the-numbers) with it.

## See also

- [Modules](modules.md): where contracts are used.
- [Branching and forking](branching.md): joins in practice.
- [Testing modules](../testing/modules.md): give a module inputs by key name.
