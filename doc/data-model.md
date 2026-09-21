# Data model

## Store

A Khepri store is an instance of a database. The Khepri application can manage
multiple Khepri stores. Each store is totally independant and a given store is
not aware of other stores.

A Khepri store contains a single tree.

A Khepri store is responsible for the replication of its tree. It can form a
cluster to make the tree replicated on several Erlang nodes. Each store has its
own cluster and a store can be standalone or a cluster, regardless of how other
stores are replicated.

## Tree and tree nodes

In a Khepri store, data is organised in a tree.

A tree has a single root node. The root node is a regular tree node. All other
tree nodes are children of the root node or another tree node. A tree node can
have many children but it can only have one parent.

A tree node has a name, except the root tree node. The name of a tree node can
be an atom or a binary.

A tree node can hold a single payload.

A tree node carries several other properties like:
* The version of the payload: each time the payload is added, modified or
  deleted, the payload version is incresed by 1.
* The version of the child list: each time a child is added or deleted, the
  child list version is increasd by 1.

## Path

A path is the way to designate a specific tree node. The path is represented as
a list of path components where each path component is the name of a tree node,
starting from the root node to the target tree node. The root node is implicit
and can be omitted by default.

A path can also use special path components to build more complex paths or when
handling both absolute and relative paths:
* `?KHEPRI_ROOT_NODE` to explicitly designate the root node
* `?THIS_KHEPRI_NODE` to explicitly designate the current tree node
* `?PARENT_KHEPRI_NODE` to explicitly designate the parent of the current tree
  node

## Path pattern

In addition to tree node names, a path can contain special components called
"path conditions" to make a path pattern.

A path condition is a condition that is evaluated against the current tree
node. For instance, a path condition may check a tree node name, a tree node
payload or a tree node property like a child list version.

Multiple conditions can be combined with logical "conditions" such as "all" or
"any".

## Payload

A tree node payload can be two things:
* a piece of data
* a stored procedure

A piece of data can be any Erlang term.

A stored procedure is an anonymous function that can be executed later throught
different means.

A tree node can have no payload at all: it is different than having an "empty"
value (whatever the definition of "empty" is, like the `undefined` atom, an
empty string, the integen `0`, etc.).
