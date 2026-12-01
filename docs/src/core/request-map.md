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

`interface!` declares the keys a module touches, with their types:

```rust
forkline::interface! {
    pub struct QuoteIo {
        read      order:    Order,
        read      coupon:   Option<Coupon>,
        engraved  price:    u64,
        tentative discount: u64,
        erased    receipt:  String,
    }
}
```

It generates the struct `QuoteIo<'a>`, a view of the map with methods for
each key. Each line is a word, the key's name and its type. The word says
what the module does with the key, and what the nodes after it can rely on:

| Word | The module | After it runs, the key |
| --- | --- | --- |
| `read` | reads it | is unchanged |
| `engraved` | writes it, every time | is there, and nothing changes or removes it again |
| `tentative` | may set or change it, or leave it alone | may or may not be there |
| `erased` | removes it, and may read it first | is gone |

A `read` of a plain type, `read order: Order`, needs the key: it must be
there whenever the node runs. A `read` of an `Option`, `read coupon:
Option<Coupon>`, takes the key if it is there. The key's type in the plan is
the type inside the `Option`.

Two rules are checked when the plan loads, and a plan that breaks either is
rejected:

- **A key a node needs is there** in every request that reaches the node,
  whatever its branches choose. Only an engraving makes a key sure to be
  there.
- **An engraved key is written once.** No node may write or erase it after
  the engraving, or write it on a path that runs alongside the engraving and
  meets it at a join. Before the engraving, the key may be written, changed
  and erased tentatively, any number of times.

[Plan checks by example](plan-checks.md) shows both rules on small plans.

Whether an engraved key is really written depends on the module's code, so
it is checked when the module runs. If a module returns without a key it
declares `engraved`, the node fails with a `Module` error, as if the module
had returned one:

```text
declares `engraved price` but returned without it (declare it `tentative` if it may not write it)
```

The request then fails like any other: see
[Errors and deadlines](errors.md).

To choose a word:

- **Reading** a key: `read key: T` if your module needs it, `read key:
  Option<T>` if it has something to do when the key is missing. Prefer the
  plain type: the plan check then proves the key is there before the plan
  loads. A key your module can't work without, read as an `Option`, turns
  that load error into a failed request.
- **Writing** a key: `engraved` if your module writes it every time and no
  node writes it again. `tentative` if it writes it only sometimes, or if
  another node changes it later; the nodes after it then read the key as an
  `Option`, until a node engraves it.
- **Removing** a key: `erased`. A join uses it to fold each path's value
  into another key and drop the original (see
  [Values at a fork](#values-at-a-fork)).

A key has one word in a contract. A module that sets a key in some requests
and removes it in others is two nodes, a `tentative` one and an `erased` one,
on the arms of a branch; or it writes the key tentatively, as an `Option`.

The methods each word gives, for a key named `key` of type `T`:

| Word | Methods |
| --- | --- |
| `read key: T` | `key()`, returning `&T` |
| `read key: Option<T>` | `key()`, returning `Option<&T>` |
| `engraved`, `tentative` | `key()`, returning `Option<&T>`; `set_key(value)`; `key_mut()`, returning `Option<&mut T>`; `key_or_default()`, the same after storing `T::default()` if the key is missing |
| `erased` | `key()`, returning `Option<&T>`; `unset_key()` |

A key the module needs comes back as the value itself, with nothing to
unwrap. The engine checks that every such key is in the map before it calls
the module, so the getter never finds it missing. The terminal node can run
after a failure anywhere, so it reads keys only as an `Option`; the plan
checks reject a terminal that needs one.

> **If you know Spring:** `read key: T` is a dependency injected through the
> constructor, `read key: Option<T>` an `Optional<T>` one, `engraved` a
> `final` field, and `tentative` a field that may still be `null`.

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

Later nodes declare `read order: Order` and read `io.order()`, a reference to
the stored value, not a copy.

Separate fields work better for values that drive routing or that different
paths change: a branch can read one field, and two paths can change two
different keys without a conflict. A whole object is less code, and is best
engraved once, as read-only input: each module then engraves what it produces
to its own new key (`price_cents`, `receipts`) instead of changing the object.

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

An engraved key never conflicts: the plan checks reject any write that could
meet it. Conflicts happen only on keys written tentatively or erased.

A conflict either drops the key (`on_conflict = "drop"`) or fails the request
with a `merge_conflict` error (`on_conflict = "error"`, the default). Both are
logged and counted in `forkline_merge_conflicts_total`. To combine values that
several paths write, have the join module engrave the combined value and erase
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
