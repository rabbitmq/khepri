# The Khepri database library

## What is Khepri?

Khepri is a replicated on-disk database library based on the [Raft consensus
algorithm](https://raft.github.io/), for Erlang and programming languages
running on top of the BEAM virtual machine (Elixir, Gleam, and so on).

The use of the Raft algorithm is a key part of Khepri:
* Raft ensures data safety
* The behaviour in case of a network problem is well known and deterministic

Data in Khepri is organised in a tree of nodes where every node, including the
root node, can hold a value. This allows more advanced patterns that a
traditional flat key/value database.

## Why Khepri?

Khepri started as a replacement for Mnesia in
[RabbitMQ](https://www.rabbitmq.com/) because Mnesia does not provide the major
benefits of the Raft consensus algorithm. The RabbitMQ team already developped
[Ra](https://github.com/rabbitmq/ra), an implementation of the Raft algorithm
to build quorum queues in RabbitMQ. It made a lot of sense to also build Khepri
to apply the same behaviour and benefits for any kind of metadata RabbitMQ
needs to handle.
