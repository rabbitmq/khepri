%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright © 2021-2026 Broadcom. All Rights Reserved. The term "Broadcom"
%% refers to Broadcom Inc. and/or its subsidiaries.
%%

%% @doc
%% Khepri private low-level API.
%%
%% This module exposes the private "low-level" API to the Khepri database and
%% state machine. Main functions correspond to Ra commands implemented by the
%% state machine. All functions in {@link khepri} are built on top of this
%% module.
%%
%% This module is private. The documentation is still visible because it may
%% help understand some implementation details. However, this module should
%% never be called directly outside of Khepri.
%%
%% == State machine history ==
%%
%% <table>
%% <tr><th>Version</th><th>What changed</th></tr>
%% <tr>
%% <td style="text-align: right; vertical-align: top;">0</td>
%% <td>Initial version</td>
%% </tr>
%% <tr>
%% <td style="text-align: right; vertical-align: top;">1</td>
%% <td>
%% <ul>
%% <li>Added deduplication mechanism:
%% <ul>
%% <li>new command option `protect_against_dups'</li>
%% <li>new commands `#dedup{}' and `#dedup_ack{}'</li>
%% <li>new state field `dedups'</li>
%% </ul></li>
%% <li>Added command `#unregister_projections{}'. The previous
%% `#unregister_projection{}' is still supported for backward-compatibility but
%% it is no longer created.</li>
%% </ul>
%% </td>
%% </tr>
%% <tr>
%% <td style="text-align: right; vertical-align: top;">2</td>
%% <td>
%% <ul>
%% <li>Changed the data structure for the reverse index used to track
%% keep-while conditions to be a prefix tree (see {@link khepri_prefix_tree}).
%% </li>
%% <li>Moved the expiration of dedups to the `tick' aux effect. This also
%% introduces a new command `#drop_dedups{}'.</li>
%% <li>Added the `delete_reason' to the list of properties that can be
%% returned. It is returned by default if the effective machine version is 2 or
%% more.</li>
%% </ul>
%% </td>
%% </tr>
%% <tr>
%% <td style="text-align: right; vertical-align: top;">3</td>
%% <td>
%% <ul>
%% <li>Added support for multi-table projections (see {@link
%% khepri_projection}).</li>
%% </ul>
%% </td>
%% </tr>
%% <tr>
%% <td style="text-align: right; vertical-align: top;">4</td>
%% <td>
%% <ul>
%% <li>Added uniform commands, replacing all existing commands.</li>
%% <li>Added `#request_snapshot{}' helper command for tests.</li>
%% <li>Started to record init arguments in the machine state.</li>
%% <li>Started to track unreleased command footprint in state machine
%% metrics.</li>
%% <li>Started to use unreleased command footprint to determine if a snapshot
%% is needed.</li>
%% <li>Started to use the last snasphot timestamp to determine if a snapshot is
%% needed.</li>
%% <li>Extended the trigger mechanism to support other types of action, in
%% addition to stored procedures. This comes with two new records: the
%% `#register_trigger_v2{}' command and `#triggered_v2{}', stored in the
%% machine state. The extended mechanism continues to support stored procedure
%% (the previous mechanism is not used with version 4).</li>
%% <li>Started to cache the list of cluster member nodenames in the machine
%% state. The machine state was modified to add the `cached_members' list at
%% its end.</li>
%% <li>Added the `where' option for triggers, to allow the caller to decide on
%% which cluster member(s) the trigger action is executed. See {@link
%% khepri:trigger_options()}.</li>
%% <li>Added support for process-lifetime-based triggers. The trigger can be
%% executed when a process exits.</li>
%% <li>Added support for process-lifetime-based `keep_while' condition. The
%% `keep_while' put option can take a PID. The tree node will be deleted as
%% soon as the associated process exits. See {@link
%% khepri_condition:keep_while()}.</li>
%% <li>Added support for "apply MFA" and "send message" trigger actions.</li>
%% </ul>
%% </td>
%% </tr>
%% <tr>
%% <td style="text-align: right; vertical-align: top;">5</td>
%% <td>
%% <ul>
%% <li>Changed the transaction return value to help distinguish the transaction
%% function return value from an error with the communication with the Ra
%% server.</li>
%% <li>Introduced aux state v1, alongside the ability to upgrade the aux state
%% record.</li>
%% <li>Moved the snapshot decision logic to the aux handler.</li>
%% <li>Changed the last snapshot request timestamp source from the monotonic
%% clock to the system time.</li>
%% <li>Got rid of the caching of the Ra system and Ra server configuration
%% managed by `khepri_cluster'; the startup of the state machine in now
%% independant.</li>
%% <li>Added support for the `initial_members' Ra server configuration
%% parameter.</li>
%% </ul>
%% </td>
%% </tr>
%% </table>

-module(khepri_machine).
-feature(maybe_expr, enable).
-behaviour(ra_machine).

-include_lib("kernel/include/logger.hrl").
-include_lib("stdlib/include/assert.hrl").

-include_lib("horus/include/horus.hrl").

-include("include/khepri.hrl").
-include("src/khepri_cluster.hrl").
-include("src/khepri_error.hrl").
-include("src/khepri_evf.hrl").
-include("src/khepri_machine.hrl").
-include("src/khepri_projection.hrl").
-include("src/khepri_ret.hrl").
-include("src/khepri_tx.hrl").
-include("src/khepri_tree.hrl").

-export([fold/5,
         fence/2,
         put/4,
         delete/3,
         transaction/5,
         register_trigger/5,
         register_projection/4,
         unregister_projections/3]).
-export([get_keep_while_conds_state/2,
         get_projections_state/2]).

%% ra_machine callbacks.
-export([init/1,
         init_aux/1,
         handle_aux/5,
         apply/3,
         state_enter/2,
         snapshot_installed/4,
         overview/1,
         version/0,
         which_module/1]).

%% For internal use only.
-export([clear_cache/1,
         ack_triggers_execution/2,
         request_snapshot/3,
         split_query_options/2,
         split_command_options/2,
         split_put_options/1,
         insert_or_update_node/6,
         delete_matching_nodes/4,
         handle_exception/1,
         process_query/3,
         process_command/3,
         does_api_comply_with/2,
         wait_for_effective_machine_version/3,
         wait_for_effective_behaviour/3,
         convert_to_uniform_command/1,
         needs_snapshot_to_fix_timestamp/1]).

%% Internal functions to access the opaque #khepri_machine{} state.
-export([is_state/1,
         ensure_is_state/1,
         get_tree/1,
         get_root/1,
         get_keep_while_conds/1,
         get_keep_while_conds_revidx/1,
         get_triggers/1,
         get_emitted_triggers/1,
         get_projections/1,
         has_projection/2,
         get_metrics/1,
         get_init_args/1,
         get_dedups/1,
         get_cached_members/1,
         get_store_id/1]).

-ifdef(TEST).
-export([do_process_sync_command/3,
         make_virgin_state/1,
         convert_state/3,
         set_tree/2,
         set_metrics/2,
         reset_metrics/1,
         compute_command_size/1,
         does_command_support_common_args/1,
         get_command_common_args/1,
         maybe_convert_to_action/4,
         set_triggers/2,
         should_request_snapshot_from_machine/1,
         needs_snapshot_after_some_time/1,
         request_snapshot_based_on_unreleased_command_footprint/1,
         take_snaspshot_timestamp/0]).
-endif.

-compile({no_auto_import, [apply/3]}).

-type props() :: #{payload_version := khepri:payload_version(),
                   child_list_version := khepri:child_list_version()}.
%% Properties attached to each node in the tree structure.

-type triggered() :: #triggered{}.
%% Record sent from {@link khepri_event_handler} to the state machine to
%% acknowledge the execution of a trigger.

-type triggered_v2() :: #triggered_v2{}.
%% Record sent from {@link khepri_event_handler} to the state machine to
%% acknowledge the execution of a trigger.
%%
%% It replaced {@link triggered/0} in the state machine version 4.

-type triggered_list() :: [khepri_machine:triggered() |
                           khepri_machine:triggered_v2()].
%% List of `#triggered{}' or `#triggered_v2{}' records.

-type command() :: #put_v{} |
                   #delete_v{} |
                   #tx_v{} |
                   #register_trigger_v{} |
                   #ack_triggered_v{} |
                   #register_projection_v{} |
                   #unregister_projections_v{} |
                   #dedup_ack_v{} |
                   #drop_dedups_v{} |
                   #request_snapshot{} |
                   #cache_members_list{}.
%% Commands specific to this Ra machine.

-type old_command() :: #put{} |
                       #delete{} |
                       #tx{} |
                       #register_trigger{} |
                       #ack_triggered{} |
                       #register_projection{} |
                       #unregister_projection{} |
                       #unregister_projections{} |
                       #dedup{} |
                       #dedup_ack{} |
                       #drop_dedups{}.
%% Old commands that are still accepted by the Ra machine but never created.
%%
%% Even though Khepri no longer creates these commands, they may still be
%% present in existing Ra log files and thus be applied after an ugprade of
%% Khepri.
%%
%% We keep them supported for backward-compatibility.

-type machine_init_args() :: #{store_id := khepri:store_id(),
                               member := ra:server_id(),
                               snapshot_interval => non_neg_integer(),
                               commands => [command() |
                                            old_command() |
                                            {machine_version,
                                             non_neg_integer(),
                                             non_neg_integer()}],
                               atom() => any()}.
%% Structure passed to {@link init/1}.

%% State machine's internal state record.
-record(khepri_machine,
        {config :: khepri_config:machine_config(),
         tree = khepri_tree:new() :: khepri_tree:tree(),
         triggers = #{} :: khepri_machine:triggers_map() |
                           khepri_machine:triggers_map_v2(),
         emitted_triggers = [] :: khepri_machine:triggered_list(),
         projections = khepri_pattern_tree:empty() ::
                       khepri_machine:projection_tree(),
         metrics = #{} :: khepri_machine:metrics(),

         %% Added in machine version 1.
         dedups = #{} :: khepri_machine:dedups_map(),

         %% Added in machine version 4.
         cached_members :: khepri_machine:cached_members_list() |
                           undefined}).

-opaque state_v4() :: #khepri_machine{}.
%% State of this Ra state machine, version 4.

-type state() :: state_v4() |
                 khepri_machine_v1:state() |
                 khepri_machine_v0:state().
%% State of this Ra state machine.

-type triggers_map() :: #{khepri:trigger_id() =>
                          #{event_filter := khepri_evf:event_filter(),
                            sproc := khepri_path:native_path()}}.
%% Internal triggers map in the machine state.

-type triggers_map_v2() :: #{khepri:trigger_id() =>
                             #{event_filter := khepri_evf:event_filter(),
                               action := khepri_event_handler:trigger_action(),
                               where := khepri_event_handler:trigger_exec_loc()
                              }}.
%% Internal triggers map in the machine state (v2).
%%
%% This new format was introduced in version 4 of the state machine to take
%% into account the execution of an MFA or the send of a message to a process.

-type metrics() :: #{applied_command_count => non_neg_integer(),
                     unreleased_command_footprint => non_neg_integer(),
                     last_snapshot_request_timestamp => integer(),

                     %% A machine state is always initialised at version 0.
                     %% When a new machine init argument was introduced, it was
                     %% ignored at init time because it was unsupported by
                     %% version 0 of the machine state and its configuration.
                     %% When the machine state was converted to the new version
                     %% that supports the new init argument, a default value
                     %% was used because the conversion function had no access
                     %% to the init arguments.
                     %%
                     %% To fix this problem, we abuse the `metrics` map in the
                     %% machine state to store the init arguments. Thanks to
                     %% this, the conversion function can use the init
                     %% arguments again to set the new configuration to the
                     %% requested value instead of the default one.
                     init_args => khepri_machine:machine_init_args()}.
%% Internal state machine metrics.

-type dedups_map() :: #{reference() => {any(), integer()}}.
%% Map to handle command deduplication.

-type cached_members_list() :: [node() | node()].
%% Non-empty list of cluster member nodenames.

-type aux_query() :: {query, query_fun(), khepri:query_options()}.
%% Query executed through the Ra aux mechanism.

-type delayed_aux_queries() :: gb_trees:tree({Term :: non_neg_integer(),
                                              ra:index(),
                                              gen_statem:from()},
                                             aux_query()).
%% Aux query that is delayed until a condition is met.
%%
%% FIXME: With the switch from a list to a `gb_trees()' structure to sort aux
%% queries by their target term and index in rabbitmq/khepri#461, the structure
%% became specific to the `{applied, {Index, Term}}' condition, and the
%% structure doesn't contain the condition anymore. We will need to change the
%% structure again if/when we introduce another condition type.

-type query_fun() :: fun((state()) -> any()) |
                     fun((ra_machine:command_meta_data(), state()) -> any()).
%% Function representing a query and used {@link process_query/3}.

-type write_ret() :: khepri:ok(khepri:node_props_map()) |
                     khepri:error().

-type tx_ret() :: khepri_tx:tx_fun_result() |
                  khepri_tx:tx_abort() |
                  no_return().

-type async_ret() :: ok.

-type projection_tree() :: khepri_pattern_tree:tree(
                             [khepri_projection:projection()]).
%% A pattern tree that holds all registered projections in the machine's state.

-type projection_map() :: #{khepri_projection:name() => khepri_path:pattern()}.
%% A mapping between the names of projections and patterns to which each
%% projection is registered.

-type api_behaviour() :: dedup_protection |
                         delete_reason_in_node_props |
                         expire_dedups_from_tick |
                         indirect_deletes_in_ret |
                         uniform_write_ret |
                         multi_table_projections |
                         uniform_commands |
                         request_snapshot |
                         extended_trigger |
                         cached_members_list |
                         process_based_keep_while |
                         transparent_tx_funs |
                         aux_state_v1 |
                         snapshot_from_aux_handler.
%% Name of a state machine API behaviour.

-export_type([write_ret/0,
              tx_ret/0,
              async_ret/0,

              machine_init_args/0,
              state/0,
              state_v4/0,
              triggers_map/0,
              triggers_map_v2/0,
              metrics/0,
              dedups_map/0,
              cached_members_list/0,
              props/0,
              triggered/0,
              triggered_v2/0,
              triggered_list/0,
              projection_tree/0,
              projection_map/0,
              api_behaviour/0,
              command/0,
              old_command/0,
              delayed_aux_queries/0]).

-define(PROJECTION_PROPS_TO_RETURN, [payload_version,
                                     child_list_version,
                                     child_list_length,
                                     child_names,
                                     payload]).

-define(DEFAULT_RA_COMMAND_CORRELATION, no_correlation).
-define(DEFAULT_RA_COMMAND_PRIORITY, normal).
-define(IS_RA_COMMAND_CORRELATION(Correlation),
        (is_integer(Correlation) orelse is_reference(Correlation))).
-define(IS_RA_COMMAND_PRIORITY(Priority),
        (Priority =:= normal orelse Priority =:= low)).

%% -------------------------------------------------------------------
%% Machine protocol.
%% -------------------------------------------------------------------

%% TODO: Verify arguments carefully to avoid the construction of an invalid
%% command.

-spec fold(StoreId, PathPattern, Fun, Acc, Options) -> Ret when
      StoreId :: khepri:store_id(),
      PathPattern :: khepri_path:pattern(),
      Fun :: khepri:fold_fun(),
      Acc :: khepri:fold_acc(),
      Options :: khepri:query_options() | khepri:tree_options(),
      Ret :: khepri:ok(NewAcc) | khepri:error(),
      NewAcc :: Acc.
%% @doc Returns all tree nodes matching the given path pattern.
%%
%% @param StoreId the name of the Ra cluster.
%% @param PathPattern the path (or path pattern) to the nodes to get.
%% @param Options query options such as `favor'.
%%
%% @returns an `{ok, NodePropsMap}' tuple with a map with zero, one or more
%% entries, or an `{error, Reason}' tuple.

fold(StoreId, PathPattern, Fun, Acc, Options)
  when ?IS_KHEPRI_STORE_ID(StoreId) andalso
       is_function(Fun, 3) ->
    PathPattern1 = khepri_path:from_string(PathPattern),
    khepri_path:ensure_is_valid(PathPattern1),
    {QueryOptions, TreeOptions} = split_query_options(StoreId, Options),
    Query = fun(State) ->
                    Tree = get_tree(State),
                    try
                        khepri_tree:fold(
                          Tree, PathPattern1, Fun, Acc, TreeOptions)
                    catch
                        Class:Reason:Stacktrace ->
                            {exception, Class, Reason, Stacktrace}
                    end
            end,
    case process_query(StoreId, Query, QueryOptions) of
        {exception, _, _, _} = Exception -> handle_exception(Exception);
        Ret                              -> Ret
    end.

-spec fence(StoreId, Timeout) -> Ret when
      StoreId :: khepri:store_id(),
      Timeout :: timeout(),
      Ret :: ok | khepri:error().
%% @doc Blocks until all updates received by the cluster leader are applied
%% locally.
%%
%% @param StoreId the name of the Ra cluster
%% @param Timeout the time limit after which the call returns with an error.
%%
%% @returns `ok' or an `{error, Reason}' tuple.

fence(StoreId, Timeout) ->
    QueryFun = fun erlang:is_tuple/1,
    Options = #{favor => consistency,
                timeout => Timeout},
    case process_query(StoreId, QueryFun, Options) of
        true                       -> ok;
        Other when Other =/= false -> Other
    end.

-spec put(StoreId, PathPattern, Payload, Options) -> Ret when
      StoreId :: khepri:store_id(),
      PathPattern :: khepri_path:pattern(),
      Payload :: khepri_payload:payload(),
      Options :: khepri:command_options() |
                 khepri:tree_options() |
                 khepri:put_options(),
      Ret :: khepri_machine:write_ret() | khepri_machine:async_ret().
%% @doc Creates or modifies a specific tree node in the tree structure.
%%
%% @param StoreId the name of the Ra cluster.
%% @param PathPattern the path (or path pattern) to the node to create or
%%        modify.
%% @param Payload the payload to put in the specified node.
%% @param Options command, tree and put options.
%%
%% @returns in the case of a synchronous put, an `{ok, NodePropsMap}' tuple
%% with a map with zero, one or more entries, or an `{error, Reason}' tuple;
%% in the case of an asynchronous put, always `ok' (the actual return value
%% may be sent by a message if a correlation ID was specified).
%%
%% @private

put(StoreId, PathPattern, Payload, Options)
  when ?IS_KHEPRI_STORE_ID(StoreId) andalso ?IS_KHEPRI_PAYLOAD(Payload) ->
    PathPattern1 = khepri_path:from_string(PathPattern),
    khepri_path:ensure_is_valid(PathPattern1),
    Payload1 = khepri_payload:prepare(Payload),
    {CommandOptions, NonCommandOptions} = split_command_options(
                                            StoreId, Options),
    ValidKeepWhile = case NonCommandOptions of
                         #{keep_while := KW} when is_pid(KW) ->
                             does_api_comply_with(
                               process_based_keep_while, StoreId);
                         _ ->
                             true
                     end,
    case ValidKeepWhile of
        true ->
            Command = case does_api_comply_with(uniform_commands, StoreId) of
                          true ->
                              {TreeOptions, PutOptions} = split_put_options(
                                                            NonCommandOptions),
                              CommandArgs = #put_v1{
                                               path = PathPattern1,
                                               payload = Payload1,
                                               put_options = PutOptions,
                                               tree_options = TreeOptions},
                              #put_v{args = CommandArgs};
                          false ->
                              #put{path = PathPattern1,
                                   payload = Payload1,
                                   options = NonCommandOptions}
                      end,
            process_command(StoreId, Command, CommandOptions);
        false ->
            ?khepri_misuse(
               unsupported_process_based_keep_while,
               #{store_id => StoreId,
                 node_path => PathPattern,
                 payload => Payload,
                 options => Options})
    end;
put(_StoreId, PathPattern, Payload, _Options) ->
    ?khepri_misuse(invalid_payload, #{path => PathPattern,
                                      payload => Payload}).

-spec delete(StoreId, PathPattern, Options) -> Ret when
      StoreId :: khepri:store_id(),
      PathPattern :: khepri_path:pattern(),
      Options :: khepri:command_options() | khepri:tree_options(),
      Ret :: khepri_machine:write_ret() | khepri_machine:async_ret().
%% @doc Deletes all tree nodes matching the path pattern.
%%
%% @param StoreId the name of the Ra cluster.
%% @param PathPattern the path (or path pattern) to the nodes to delete.
%% @param Options command options such as the command type.
%%
%% @returns in the case of a synchronous delete, an `{ok, NodePropsMap}' tuple
%% with a map with zero, one or more entries, or an `{error, Reason}' tuple;
%% in the case of an asynchronous put, always `ok' (the actual return value
%% may be sent by a message if a correlation ID was specified).

delete(StoreId, PathPattern, Options) when ?IS_KHEPRI_STORE_ID(StoreId) ->
    PathPattern1 = khepri_path:from_string(PathPattern),
    khepri_path:ensure_is_valid(PathPattern1),
    {CommandOptions, TreeOptions} = split_command_options(StoreId, Options),
    %% TODO: Ensure `PutOptions' are not set in `Options'.
    Command = case does_api_comply_with(uniform_commands, StoreId) of
                  true ->
                      CommandArgs = #delete_v1{path = PathPattern1,
                                               tree_options = TreeOptions},
                      #delete_v{args = CommandArgs};
                  false ->
                      #delete{path = PathPattern1,
                              options = TreeOptions}
              end,
    process_command(StoreId, Command, CommandOptions).

-spec transaction(StoreId, FunOrPath, Args, ReadWrite, Options) -> Ret when
      StoreId :: khepri:store_id(),
      FunOrPath :: Fun | PathPattern,
      Fun :: khepri_tx:tx_fun(),
      PathPattern :: khepri_path:pattern(),
      Args :: list(),
      ReadWrite :: ro | rw | auto,
      Options :: khepri:command_options() | khepri:query_options(),
      Ret :: khepri_machine:tx_ret() | khepri_machine:async_ret().
%% @doc Runs a transaction and returns the result.
%%
%% In the case of a synchronous transaction, the transaction function, whether
%% it is an anonymous function or a store procedure, is executed as if Khepri
%% was not involved: the return value of {@link transaction/5} is the return
%% value of the transaction function.
%%
%% If the transaction function throws an exception, the exception is raised as
%% is. If there is an error with the communication with the store, a new
%% exception is raised with the error.
%%
%% In the case of an asynchronous transaction, `ok' is always returned.
%%
%% @param StoreId the name of the Ra cluster.
%% @param FunOrPath an arbitrary anonymous function or a path pattern pointing
%%        to a stored procedure.
%% @param Args a list of arguments to pass to `FunOrPath'.
%% @param ReadWrite the read/write or read-only nature of the transaction.
%% @param Options command options such as the command type.
%%
%% @returns in the case of a synchronous transaction, `Result' where `Result'
%% is the return value of `FunOrPath' execution; in the case of an asynchronous
%% transaction, always `ok' (the actual return value may be sent by a message
%% if a correlation ID was specified).

transaction(StoreId, Fun, Args, auto = ReadWrite, Options)
  when ?IS_KHEPRI_STORE_ID(StoreId) andalso
       is_list(Args) andalso
       is_function(Fun, length(Args)) andalso
       is_map(Options) ->
    case khepri_tx_adv:to_standalone_fun(Fun, ReadWrite) of
        StandaloneFun when ?IS_HORUS_STANDALONE_FUN(StandaloneFun) ->
            Options1 = remove_query_options(Options),
            {CommandOptions, _} = split_command_options(StoreId, Options1),
            readwrite_transaction(
              StoreId, StandaloneFun, Args, CommandOptions);
        _ ->
            Options1 = remove_command_options(Options),
            {QueryOptions, _} = split_query_options(StoreId, Options1),
            readonly_transaction(StoreId, Fun, Args, QueryOptions)
    end;
transaction(StoreId, PathPattern, Args, auto, Options)
  when ?IS_KHEPRI_STORE_ID(StoreId) andalso
       ?IS_KHEPRI_PATH_PATTERN(PathPattern) andalso
       is_list(Args) andalso
       is_map(Options) ->
    PathPattern1 = khepri_path:from_string(PathPattern),
    khepri_path:ensure_is_valid(PathPattern1),
    Options1 = remove_query_options(Options),
    {CommandOptions, _} = split_command_options(StoreId, Options1),
    readwrite_transaction(StoreId, PathPattern1, Args, CommandOptions);
transaction(StoreId, Fun, Args, rw = ReadWrite, Options)
  when ?IS_KHEPRI_STORE_ID(StoreId) andalso
       is_list(Args) andalso
       is_function(Fun, length(Args)) andalso
       is_map(Options) ->
    StandaloneFun = khepri_tx_adv:to_standalone_fun(Fun, ReadWrite),
    Options1 = remove_query_options(Options),
    {CommandOptions, _} = split_command_options(StoreId, Options1),
    readwrite_transaction(StoreId, StandaloneFun, Args, CommandOptions);
transaction(StoreId, PathPattern, Args, rw, Options)
  when ?IS_KHEPRI_STORE_ID(StoreId) andalso
       ?IS_KHEPRI_PATH_PATTERN(PathPattern) andalso
       is_list(Args) andalso
       is_map(Options) ->
    PathPattern1 = khepri_path:from_string(PathPattern),
    khepri_path:ensure_is_valid(PathPattern1),
    Options1 = remove_query_options(Options),
    {CommandOptions, _} = split_command_options(StoreId, Options1),
    readwrite_transaction(StoreId, PathPattern1, Args, CommandOptions);
transaction(StoreId, Fun, Args, ro, Options)
  when ?IS_KHEPRI_STORE_ID(StoreId) andalso
       is_list(Args) andalso
       is_function(Fun, length(Args)) andalso
       is_map(Options) ->
    Options1 = remove_command_options(Options),
    {QueryOptions, _} = split_query_options(StoreId, Options1),
    readonly_transaction(StoreId, Fun, Args, QueryOptions);
transaction(StoreId, PathPattern, Args, ro, Options)
  when ?IS_KHEPRI_STORE_ID(StoreId) andalso
       ?IS_KHEPRI_PATH_PATTERN(PathPattern) andalso
       is_list(Args) andalso
       is_map(Options) ->
    PathPattern1 = khepri_path:from_string(PathPattern),
    khepri_path:ensure_is_valid(PathPattern1),
    Options1 = remove_command_options(Options),
    {QueryOptions, _} = split_query_options(StoreId, Options1),
    readonly_transaction(StoreId, PathPattern1, Args, QueryOptions);
transaction(StoreId, Fun, Args, ReadWrite, Options)
  when ?IS_KHEPRI_STORE_ID(StoreId) andalso
       is_function(Fun) andalso
       is_list(Args) andalso
       is_atom(ReadWrite) andalso
       is_map(Options) ->
    {arity, Arity} = erlang:fun_info(Fun, arity),
    ?khepri_misuse(
       denied_tx_fun_with_invalid_args,
       #{'fun' => Fun, arity => Arity, args => Args}).

-spec readonly_transaction(StoreId, FunOrPath, Args, Options) -> Ret when
      StoreId :: khepri:store_id(),
      FunOrPath :: Fun | PathPattern,
      Fun :: khepri_tx:tx_fun(),
      PathPattern :: khepri_path:pattern(),
      Args :: list(),
      Options :: khepri:query_options(),
      Ret :: khepri_machine:tx_ret().

readonly_transaction(StoreId, FunOrPath, Args, Options)
  when is_list(Args) andalso
       (is_function(FunOrPath, length(Args)) orelse
        ?IS_KHEPRI_PATH_PATTERN(FunOrPath)) ->
    Query = fun(Meta, State) ->
                    %% It is a read-only transaction, therefore we assert that
                    %% the state is unchanged and that there are no side
                    %% effects.
                    {State1, Ret, []} = execute_tx(
                                          State, FunOrPath, Args, false,
                                          Meta),
                    assert_equal(State, State1),
                    Ret
            end,
    Ret = process_query(StoreId, Query, Options),
    handle_tx_ret(StoreId, Ret).

-spec readwrite_transaction(StoreId, FunOrPath, Args, Options) -> Ret when
      StoreId :: khepri:store_id(),
      FunOrPath :: Fun | PathPattern,
      Fun :: horus:horus_fun(),
      PathPattern :: khepri_path:pattern(),
      Args :: list(),
      Options :: khepri:command_options(),
      Ret :: khepri_machine:tx_ret() | khepri_machine:async_ret().

readwrite_transaction(
  StoreId, Fun, Args, Options)
  when is_list(Args) andalso
       (is_function(Fun, length(Args)) orelse
        ?IS_HORUS_STANDALONE_FUN(Fun, length(Args))) ->
    readwrite_transaction1(StoreId, Fun, Args, Options);
readwrite_transaction(
  StoreId, PathPattern, Args, Options)
  when ?IS_KHEPRI_PATH_PATTERN(PathPattern) andalso is_list(Args) ->
    PathPattern1 = khepri_path:from_string(PathPattern),
    khepri_path:ensure_is_valid(PathPattern1),
    readwrite_transaction1(StoreId, PathPattern1, Args, Options).

readwrite_transaction1(StoreId, StandaloneFunOrPath, Args, Options) ->
    Command = case does_api_comply_with(uniform_commands, StoreId) of
                  true ->
                      CommandArgs = #tx_v1{'fun' = StandaloneFunOrPath,
                                           args = Args},
                      #tx_v{args = CommandArgs};
                  false ->
                      #tx{'fun' = StandaloneFunOrPath, args = Args}
              end,
    Options1 = maps:merge(#{protect_against_dups => true}, Options),
    Ret = process_command(StoreId, Command, Options1),
    case select_command_type(Options1) of
        sync ->
            handle_tx_ret(StoreId, Ret);
        {async, _, _} ->
            ?assertEqual(ok, Ret),
            Ret
    end.

handle_tx_ret(StoreId, Ret) ->
    TxSubmissionError = ?khepri_error(
                           tx_submission_error,
                           #{store_id => StoreId,
                             reason => Ret}),
    case Ret of
        {txfun_ret, TxRet} ->
            TxRet;
        {exception, Class, ?TX_ABORT(Reason), Stacktrace} ->
            %% `khepri_tx:abort/1' is deprecated. Any exception can be used
            %% directly.
            Reason1 = {error, Reason},
            handle_exception({exception, Class, Reason1, Stacktrace});
        {exception, _, _, _} = Exception ->
            handle_exception(Exception);
        _ ->
            case does_api_comply_with(transparent_tx_funs, StoreId) of
                true ->
                    %% Any return value that does not come from the transaction
                    %% function is raised as an exception.
                    erlang:error(TxSubmissionError);
                false ->
                    %% We need to support old machine code that did not wrap
                    %% the transaction function return value in `{txfun_ret,
                    %% _}'.
                    case Ret of
                        {error, Reason}
                          when Reason == noproc orelse Reason == nodedown orelse
                               Reason == shutdown orelse Reason == normal orelse
                               Reason == timeout ->
                            %% Either the state machine does not support the behaviour, or
                            %% the Ra server is down and we could not determine
                            %% which behaviours it supported.
                            %%
                            %% For the common errors that we can get from query
                            %% and command processing, we raise an exception.
                            erlang:error(TxSubmissionError);
                        _ ->
                            %% We can only return the value as is because we
                            %% can't tell the source of that return value. We
                            %% assume it is from the transaction function.
                            Ret
                    end
            end
    end.

handle_exception(
  {exception, error, ?khepri_exception(_, _) = Reason, _Stacktrace}) ->
    %% If the exception is a programming misuse of Khepri, we
    %% re-throw a new exception instead of using `erlang:raise()'.
    %%
    %% The reason is that the default stacktrace is limited to 8 frames by
    %% default (see `erlang:system_flag(backtrace_depth, Depth)' to reconfigure
    %% it). Most if not all of those 8 frames might be taken by Khepri's
    %% internal calls, making the stacktrace uninformative to the caller.
    %%
    %% By throwing a new exception, we increase the chance that there
    %% is a frame pointing to the transaction function.
    ?khepri_misuse(Reason);
handle_exception(
  {exception, Class, Reason, Stacktrace}) ->
    erlang:raise(Class, Reason, Stacktrace).

-spec register_trigger(
        StoreId, TriggerId, EventFilter, Action, Options) ->
    Ret when
      StoreId :: khepri:store_id(),
      TriggerId :: khepri:trigger_id(),
      EventFilter :: khepri_evf:event_filter_or_compat(),
      Action :: StoredProcPath |
                MFA |
                Pid |
                khepri_event_handler:trigger_action(),
      StoredProcPath :: khepri_path:path(),
      MFA :: {module(), atom(), list()},
      Pid :: pid(),
      Options :: khepri:command_options() | khepri:trigger_options(),
      Ret :: ok | khepri:error().
%% @doc Registers a trigger.
%%
%% @param StoreId the name of the Ra cluster.
%% @param TriggerId the name of the trigger.
%% @param EventFilter the event filter used to associate an event with a
%%        stored procedure.
%% @param Action the path to a stored procedure to execute when the
%%        corresponding event occurs, or PID to send a message to, or a
%%        "wrapped action".
%% @param Options command and trigger options map.
%%
%% @returns `ok' if the trigger was registered, an `{error, Reason}' tuple
%% otherwise.

register_trigger(StoreId, TriggerId, EventFilter, Action, Options)
  when ?IS_KHEPRI_STORE_ID(StoreId) ->
    EventFilter1 = khepri_evf:wrap(EventFilter),
    Action1 = maybe_convert_to_action(StoreId, TriggerId, EventFilter, Action),
    {CommandOptions, NonCommandOptions} = split_command_options(
                                            StoreId, Options),
    case does_api_comply_with(uniform_commands, StoreId) of
        true ->
            register_trigger_versioned(
              StoreId, TriggerId, EventFilter1, Action1,
              CommandOptions, NonCommandOptions);
        false ->
            register_trigger_nonversioned(
              StoreId, TriggerId, EventFilter1, Action1,
              CommandOptions, NonCommandOptions)
    end.

register_trigger_nonversioned(
  StoreId, TriggerId, EventFilter, StoredProcPath,
  CommandOptions, NonCommandOptions) ->
    UnsupportedOptions = maps:filter(
                           fun
                               (where, _) -> true;
                               (_, _)     -> false
                           end, NonCommandOptions),
    if
        UnsupportedOptions =:= #{} ->
            Command = #register_trigger{id = TriggerId,
                                        event_filter = EventFilter,
                                        sproc = StoredProcPath},
            process_command(StoreId, Command, CommandOptions);
        true ->
            ?khepri_misuse(
               unsupported_trigger_options,
               #{trigger_id => TriggerId,
                 event_filter => EventFilter,
                 options => UnsupportedOptions})
    end.

register_trigger_versioned(
  StoreId, TriggerId, EventFilter, Action,
  CommandOptions, NonCommandOptions) ->
    ?assert(does_api_comply_with(extended_trigger, StoreId)),
    NonCommandOptions1 = case NonCommandOptions of
                             #{where := local} ->
                                 %% Interpret the `local' value and replace it
                                 %% with this node name.
                                 Where = {member, node()},
                                 NonCommandOptions#{where => Where};
                             _ ->
                                 NonCommandOptions
                         end,
    CommandArgs = #register_trigger_v1{
                     id = TriggerId,
                     event_filter = EventFilter,
                     action = Action,
                     options = NonCommandOptions1},
    Command = #register_trigger_v{args = CommandArgs},
    process_command(StoreId, Command, CommandOptions).

-spec maybe_convert_to_action(StoreId, TriggerId, EventFilter, Action) ->
    NewAction when
      StoreId :: khepri:store_id(),
      TriggerId :: khepri:trigger_id(),
      EventFilter :: khepri_evf:event_filter_or_compat(),
      Action :: StoredProcPath |
                MFA |
                Pid |
                khepri_event_handler:trigger_action(),
      StoredProcPath :: khepri_path:path(),
      MFA :: {module(), atom(), list()},
      Pid :: pid(),
      NewAction :: NewStoredProcPath |
                   khepri_event_handler:trigger_action(),
      NewStoredProcPath :: khepri_path:native_path().

maybe_convert_to_action(StoreId, _TriggerId, _EventFilter, StoredProcPath)
  when ?IS_KHEPRI_PATH_PATTERN(StoredProcPath) ->
    StoredProcPath1 = khepri_path:from_string(StoredProcPath),
    khepri_path:ensure_is_valid(StoredProcPath1),
    case does_api_comply_with(extended_trigger, StoreId) of
        true ->
            StoredProcPath2 = khepri_path:realpath(StoredProcPath1),
            {sproc, StoredProcPath2};
        false ->
            StoredProcPath1
    end;
maybe_convert_to_action(
  StoreId, TriggerId, EventFilter, {Mod, Func, Args} = MFA)
  when is_atom(Mod) andalso is_atom(Func) andalso is_list(Args) ->
    case does_api_comply_with(extended_trigger, StoreId) of
        true ->
            {apply, MFA};
        false ->
            ?khepri_misuse(
               unsupported_trigger_action,
               #{trigger_id => TriggerId,
                 event_filter => EventFilter,
                 action => MFA})
    end;
maybe_convert_to_action(StoreId, TriggerId, EventFilter, Pid)
  when is_pid(Pid) ->
    case does_api_comply_with(extended_trigger, StoreId) of
        true ->
            {send, Pid, undefined};
        false ->
            ?khepri_misuse(
               unsupported_trigger_action,
               #{trigger_id => TriggerId,
                 event_filter => EventFilter,
                 action => Pid})
    end;
maybe_convert_to_action(StoreId, TriggerId, EventFilter, Action) ->
    case does_api_comply_with(extended_trigger, StoreId) of
        true ->
            case Action of
                {sproc, StoredProcPath}
                  when ?IS_KHEPRI_PATH_PATTERN(StoredProcPath) ->
                    khepri_path:ensure_is_valid(StoredProcPath),
                    StoredProcPath1 = khepri_path:realpath(StoredProcPath),
                    {sproc, StoredProcPath1};
                {apply, {Mod, Func, Args}}
                  when is_atom(Mod) andalso
                       is_atom(Func) andalso
                       is_list(Args) ->
                    Action;
                {send, Pid, _Priv}
                  when is_pid(Pid) ->
                    Action;
                _ ->
                    ?khepri_misuse(
                       unsupported_trigger_action,
                       #{trigger_id => TriggerId,
                         event_filter => EventFilter,
                         action => Action})
            end;
        false ->
            case Action of
                {sproc, StoredProcPath}
                  when ?IS_KHEPRI_PATH_PATTERN(StoredProcPath) ->
                    khepri_path:ensure_is_valid(StoredProcPath),
                    StoredProcPath1 = khepri_path:realpath(StoredProcPath),
                    StoredProcPath1;
                _ ->
                    ?khepri_misuse(
                       unsupported_trigger_action,
                       #{trigger_id => TriggerId,
                         event_filter => EventFilter,
                         action => Action})
            end
    end.

-spec register_projection(StoreId, PathPattern, Projection, Options) ->
    Ret when
      StoreId :: khepri:store_id(),
      PathPattern :: khepri_path:pattern(),
      Projection :: khepri_projection:projection(),
      Options :: khepri:command_options(),
      Ret :: ok | khepri:error().
%% @doc Registers a projection.
%%
%% @param StoreId the name of the Ra cluster.
%% @param PathPattern the pattern of tree nodes which should be projected.
%% @param Projection the projection record created with {@link
%%        khepri_projection:new/3}.
%% @param Options command options such as the command type.
%%
%% @returns `ok' if the projection was registered, an `{error, Reason}' tuple
%% otherwise.

register_projection(
  StoreId, PathPattern0,
  #khepri_projection{name = Name,
                     projection_fun = ProjectionFun,
                     ets_options = EtsOptions} = Projection,
  Options)
  when is_atom(Name) andalso
       ?ARE_PROJECTION_ETS_OPTIONS(EtsOptions) andalso
       (?IS_HORUS_STANDALONE_FUN(ProjectionFun) orelse
        ProjectionFun =:= copy) ->
    Timeout = get_timeout(Options),
    T0 = khepri_utils:start_timeout_window(Timeout),
    Compatible = khepri_projection:check_compatibility_with_store(
                   StoreId, Projection, Timeout),
    case Compatible of
        ok ->
            NewTimeout = khepri_utils:end_timeout_window(Timeout, T0),
            Options1 = Options#{timeout => NewTimeout},

            PathPattern = khepri_path:from_string(PathPattern0),
            khepri_path:ensure_is_valid(PathPattern),
            Command = case does_api_comply_with(uniform_commands, StoreId) of
                          true ->
                              CommandArgs = #register_projection_v1{
                                               pattern = PathPattern,
                                               projection = Projection},
                              #register_projection_v{args = CommandArgs};
                          false ->
                              #register_projection{pattern = PathPattern,
                                                   projection = Projection}
                      end,
            process_command(StoreId, Command, Options1);
        {error, _Reason} = Error ->
            Error
    end.

-spec unregister_projections(StoreId, Names, Options) -> Ret when
      StoreId :: khepri:store_id(),
      Names :: all | [khepri_projection:name()],
      Options :: khepri:command_options(),
      Ret :: khepri:ok(khepri_machine:projection_map()) | khepri:error().
%% @doc Removes the given projections from the store.
%%
%% `Names' may either be a list of projection names to remove or the atom
%% `all'. When `all' is passed, every projection in the store is removed.
%%
%% @param StoreId the name of the Ra cluster.
%% @param Names the names of projections to unregister or the atom `all' to
%%        remove all projections.
%% @param Options command options such as the command type.
%%
%% @returns `{ok, ProjectionMap}' if the command succeeds, `{error, Reason}'
%% otherwise. The `ProjectionMap' is a map with projection names ({@link
%% khepri_projection:name()} keys associated to the pattern to which each
%% projection was registered.

unregister_projections(StoreId, Names, Options)
  when ?IS_KHEPRI_STORE_ID(StoreId) andalso
       (Names =:= all orelse is_list(Names)) andalso
       is_map(Options) ->
    Command = case does_api_comply_with(uniform_commands, StoreId) of
                  true ->
                      CommandArgs = #unregister_projections_v1{names = Names},
                      #unregister_projections_v{args = CommandArgs};
                  false ->
                      #unregister_projections{names = Names}
              end,
    process_command(StoreId, Command, Options).

-spec ack_triggers_execution(StoreId, TriggeredActions) ->
    Ret when
      StoreId :: khepri:store_id(),
      TriggeredActions :: khepri_machine:triggered_list(),
      Ret :: ok | khepri:error().
%% @doc Acknowledges the execution of a trigger.
%%
%% This is part of a mechanism to ensure that a trigger is executed at least
%% once.
%%
%% @private

ack_triggers_execution(StoreId, TriggeredActions)
  when ?IS_KHEPRI_STORE_ID(StoreId) ->
    Command = case does_api_comply_with(uniform_commands, StoreId) of
                  true ->
                      CommandArgs = #ack_triggered_v1{
                                       triggered = TriggeredActions},
                      #ack_triggered_v{args = CommandArgs};
                  false ->
                      #ack_triggered{triggered = TriggeredActions}
              end,
    process_command(StoreId, Command, #{async => true}).

-spec request_snapshot(StoreId, Reason, Options) ->
    Ret when
      StoreId :: khepri:store_id(),
      Reason :: string(),
      Options :: khepri:command_options(),
      Ret :: ok | khepri:error().
%% @doc Requests that a snapshot of the machine state is taken.
%%
%% @private

request_snapshot(StoreId, Reason, Options) when ?IS_KHEPRI_STORE_ID(StoreId) ->
    case does_api_comply_with(request_snapshot, StoreId) of
        true ->
            CommandArgs = #request_snapshot_v1{reason = Reason},
            Command = #request_snapshot{args = CommandArgs},
            process_command(StoreId, Command, Options);
        false ->
            ok
    end.

-spec get_keep_while_conds_state(StoreId, Options) -> Ret when
      StoreId :: khepri:store_id(),
      Options :: khepri:query_options(),
      Ret :: khepri:ok(khepri_tree:keep_while_conds_map()) | khepri:error().
%% @doc Returns the `keep_while' conditions internal state.
%%
%% The returned state consists of all the `keep_while' condition set so far.
%% However, it doesn't include the reverse index.
%%
%% @param StoreId the name of the Ra cluster.
%%
%% @returns the `keep_while' conditions internal state.
%%
%% @private

get_keep_while_conds_state(StoreId, Options)
  when ?IS_KHEPRI_STORE_ID(StoreId) ->
    Query = fun(State) ->
                    KeepWhileConds = get_keep_while_conds(State),
                    {ok, KeepWhileConds}
            end,
    process_query(StoreId, Query, Options).

-spec get_projections_state(StoreId, Options) -> Ret when
      StoreId :: khepri:store_id(),
      Options :: khepri:query_options(),
      Ret :: khepri:ok(ProjectionTree) | khepri:error(),
      ProjectionTree :: khepri_machine:projection_tree().
%% @doc Returns the `projections' internal state.
%%
%% The returned state is a pattern tree containing the projections registered
%% in the store. (See {@link khepri_pattern_tree:tree()} and {@link
%% khepri_projection:projection()}.)
%%
%% @see khepri_pattern_tree.
%% @see khepri_projection.
%%
%% @private

get_projections_state(StoreId, Options)
  when ?IS_KHEPRI_STORE_ID(StoreId) ->
    Query = fun(State) ->
                    Projections = get_projections(State),
                    {ok, Projections}
            end,
    process_query(StoreId, Query, Options).

-spec split_query_options(StoreId, Options) ->
    {QueryOptions, TreeOptions} when
      StoreId :: khepri:store_id(),
      Options :: QueryOptions | TreeOptions,
      QueryOptions :: khepri:query_options(),
      TreeOptions :: khepri:tree_options().
%% @private

split_query_options(StoreId, Options) ->
    Options1 = set_default_options(StoreId, Options),
    maps:fold(
      fun
          (Option, Value, {Q, T}) when
                Option =:= condition orelse
                Option =:= timeout orelse
                Option =:= favor ->
              Q1 = Q#{Option => Value},
              {Q1, T};
          (props_to_return, [], {Q, T}) ->
              {Q, T};
          (Option, Value, {Q, T}) when
                Option =:= expect_specific_node orelse
                Option =:= props_to_return orelse
                Option =:= include_root_props orelse
                Option =:= return_indirect_deletes ->
              T1 = T#{Option => Value},
              {Q, T1}
      end, {#{}, #{}}, Options1).

-spec split_command_options(StoreId, Options) ->
    {CommandOptions, NonCommandOptions} when
      StoreId :: khepri:store_id(),
      Options :: CommandOptions | NonCommandOptions,
      CommandOptions :: khepri:command_options(),
      NonCommandOptions :: khepri:tree_options() |
                           khepri:put_options() |
                           khepri:trigger_options().
%% @private

split_command_options(StoreId, Options) ->
    Options1 = set_default_options(StoreId, Options),
    maps:fold(
      fun
          (Option, Value, {C, NC}) when
                Option =:= reply_from orelse
                Option =:= timeout orelse
                Option =:= async ->
              C1 = C#{Option => Value},
              {C1, NC};
          (props_to_return, [], Acc) ->
              Acc;
          (Option, Value, {C, NC}) when
                Option =:= expect_specific_node orelse
                Option =:= props_to_return orelse
                Option =:= include_root_props orelse
                Option =:= return_indirect_deletes ->
              NC1 = NC#{Option => Value},
              {C, NC1};
          (keep_while, KeepWhile, {C, NC}) ->
              %% `keep_while' is kept in `NonCommandOptions' here. The state
              %% machine will extract it in `apply()'.
              KeepWhile1 = khepri_condition:ensure_native_keep_while(
                             KeepWhile),
              NC1 = NC#{keep_while => KeepWhile1},
              {C, NC1};
          (where, Where, {C, NC}) ->
              %% `where' is kept in `NonCommandOptions' here. The state
              %% machine will extract it in `apply()'.
              NC1 = NC#{where => Where},
              {C, NC1}
      end, {#{}, #{}}, Options1).

-spec split_put_options(NonCommandOptions) -> {TreeOptions, PutOptions} when
      NonCommandOptions :: TreeOptions | PutOptions,
      TreeOptions :: khepri:tree_options(),
      PutOptions :: khepri:put_options().
%% @private

split_put_options(NonCommandOptions) ->
    maps:fold(
      fun
          (keep_while, KeepWhile, {T, P}) ->
              P1 = P#{keep_while => KeepWhile},
              {T, P1};
          (Option, Value, {T, P}) ->
              T1 = T#{Option => Value},
              {T1, P}
      end, {#{}, #{}}, NonCommandOptions).

remove_query_options(Options) ->
    maps:filter(
      fun
          (condition, _Value) -> false;
          (favor, _Value) -> false;
          (_Option, _Value) -> true
      end, Options).

remove_command_options(Options) ->
    maps:filter(
      fun
          (async, _Value) -> false;
          (protect_against_dups, _Value) -> false;
          (reply_from, _Value) -> false;
          (_Option, _Value) -> true
      end, Options).

set_default_options(StoreId, Options) ->
    %% By default, return payload-related properties. The caller can set
    %% `props_to_return' to an empty map to get a minimal return value.
    Options1 = case Options of
                   #{props_to_return := _} ->
                       Options;
                   _ ->
                       Options#{props_to_return => ?DEFAULT_PROPS_TO_RETURN}
               end,
    %% We need to remove `delete_reason' from the list if the whole cluster is
    %% still using a machine version that doesn't know about it. Otherwise old
    %% versions of Khepri will crash when gathering the properties.
    PropsToReturn0 = maps:get(props_to_return, Options1),
    KeepDeleteReason = does_api_comply_with(
                         delete_reason_in_node_props, StoreId),
    PropsToReturn1 = case KeepDeleteReason of
                         true ->
                             PropsToReturn0;
                         false ->
                             %% `delete_reason' was added in machine version
                             %% 2. Also, previous versions didn't ignore
                             %% unknown props_to_return and crashed.
                             PropsToReturn0 -- [delete_reason]
                     end,
    Options2 = Options1#{props_to_return => PropsToReturn1},
    Options2.

-spec process_command(StoreId, Command, Options) -> Ret when
      StoreId :: khepri:store_id(),
      Command :: command() | old_command(),
      Options :: khepri:command_options(),
      Ret :: any().
%% @doc Processes a command which is appended to the Ra log and processed by
%% this state machine code.
%%
%% `Command' may modify the state of the machine.
%%
%% The command associated code is executed in the context of the state machine
%% process on each Ra members.
%%
%% @param StoreId the name of the Ra cluster.
%%
%% @returns the result of the command or an "error" tuple.
%%
%% @private

process_command(StoreId, Command, Options) ->
    Command1 = compute_command_size(Command),
    CommandType = select_command_type(Options),
    case CommandType of
        sync ->
            process_sync_command(StoreId, Command1, Options);
        {async, Correlation, Priority} ->
            process_async_command(
              StoreId, Command1, Correlation, Priority)
    end.

process_sync_command(
  StoreId, Command, #{protect_against_dups := true} = Options) ->
    %% The deduplication mechanism was added to machine version 1.
    case does_api_comply_with(dedup_protection, StoreId) of
        true ->
            %% When `protect_against_dups' is true, we wrap the command inside
            %% a #dedup{} one to give it a unique reference. This is used for
            %% non-idempotent commands which could be replayed when there is a
            %% change of leadership in the Ra cluster. The state machine uses
            %% this reference to remember what it replied to a given
            %% reference.
            %%
            %% `do_process_sync_command/3' is responsible for the retry loop
            %% like with any other commands. Once it returned, we cast a
            %% #dedup_ack{} command with the same reference to let the machine
            %% know it can forget about that reference and the associated
            %% reply.
            CommandRef = make_ref(),

            %% We can't keep a dedup entry forever in the machine state if the
            %% initial caller never acknowledges the reply. Therefore we set
            %% an expiration time after which the entry will be dropped.
            %%
            %% We base this expiry on the command's timeout. If it's
            %% `infinity' we default to 15 minutes from now.
            Now = erlang:system_time(millisecond),
            Expiry = case get_timeout(Options) of
                         infinity -> Now + 15 * 60 * 1000;
                         Timeout  -> Now + Timeout
                     end,

            {
             DedupEnabledCommand,
             DedupAckCommand
            } = case does_command_support_common_args(Command) of
                    true ->
                        %% With the uniform commands, the dedup attributes (ref
                        %% and expiry) are passed with the command in its
                        %% common arguments.
                        Command1 = set_dedup_args(Command, CommandRef, Expiry),
                        DedupAckArgs = #dedup_ack_v1{ref = CommandRef},
                        DedupAck = #dedup_ack_v{args = DedupAckArgs},
                        {Command1, DedupAck};
                    false ->
                        %% Before the conversion to uniform commands, the dedup
                        %% attributes were passed using a dedicated `#dedup{}'
                        %% command that embedded the actual command.
                        DedupCommand = #dedup{ref = CommandRef,
                                              expiry = Expiry,
                                              command = Command},
                        DedupAck = #dedup_ack{ref = CommandRef},
                        {DedupCommand, DedupAck}
                end,
            Ret = do_process_sync_command(
                    StoreId, DedupEnabledCommand, Options),

            %% We acknowledge that we received the reply and all duplicates
            %% can be ignored.
            Dest = leader_id_or_local(StoreId),
            sending_async_command(Dest),
            _ = ra:pipeline_command(Dest, DedupAckCommand),
            Ret;
        false ->
            do_process_sync_command(StoreId, Command, Options)
    end;
process_sync_command(
  StoreId, Command, Options) ->
    do_process_sync_command(StoreId, Command, Options).

do_process_sync_command(StoreId, Command, Options) ->
    ThisNode = node(),
    RaServer = khepri_cluster:node_to_member(StoreId, ThisNode),
    Timeout = get_timeout(Options),
    ReplyFrom = maps:get(reply_from, Options, {member, RaServer}),
    CommandOptions = #{timeout => Timeout, reply_from => ReplyFrom},
    T0 = khepri_utils:start_timeout_window(Timeout),
    Dest = leader_id_or(StoreId, RaServer),
    sending_sync_command(Dest),
    case ra:process_command(Dest, Command, CommandOptions) of
        {ok, Ret, _LeaderId} ->
            ?raise_exception_if_any(Ret);
        {timeout, _LeaderId} ->
            {error, timeout};
        {error, Reason} = Error
          when ?HAS_TIME_LEFT(Timeout) andalso
               (Reason == noproc orelse Reason == nodedown orelse
                Reason == shutdown orelse Reason == normal) ->
            %% We retry the command if either:
            %% - the command was sent directly to a remote server, or
            %% - the command was sent to the local server and it is still
            %%   alive.
            ShouldRetry = (Dest =/= RaServer orelse
                           khepri_utils:is_ra_server_alive(RaServer)),
            case ShouldRetry of
                true ->
                    %% The follower doesn't know about the new leader yet.
                    %% Retry again after waiting a bit.
                    NewTimeout0 = khepri_utils:end_timeout_window(Timeout, T0),
                    NewTimeout = khepri_utils:sleep(
                                   ?TRANSIENT_ERROR_RETRY_INTERVAL,
                                   NewTimeout0),
                    Options1 = Options#{timeout => NewTimeout},
                    do_process_sync_command(StoreId, Command, Options1);
                false ->
                    Error
            end;
        {error, _} = Error ->
            Error
    end.

process_async_command(
  StoreId, Command, ?DEFAULT_RA_COMMAND_CORRELATION = Correlation, Priority) ->
    ThisNode = node(),
    RaServer = khepri_cluster:node_to_member(StoreId, ThisNode),
    sending_async_command_locally(StoreId),
    ra:pipeline_command(RaServer, Command, Correlation, Priority);
process_async_command(
  StoreId, Command, Correlation, Priority) ->
    Dest = leader_id_or_local(StoreId),
    sending_async_command(Dest),
    ra:pipeline_command(Dest, Command, Correlation, Priority).

-spec select_command_type(Options) -> CommandType when
      Options :: khepri:command_options(),
      CommandType :: sync | {async, Correlation, Priority},
      Correlation :: ra_server:command_correlation() |
                     ?DEFAULT_RA_COMMAND_CORRELATION,
      Priority :: ra_server:command_priority().
%% @doc Selects the command type depending on what the caller wants.
%%
%% @private

select_command_type(Options) when not is_map_key(async, Options) ->
    sync;
select_command_type(#{async := false}) ->
    sync;
select_command_type(#{async := true}) ->
    {async, ?DEFAULT_RA_COMMAND_CORRELATION, ?DEFAULT_RA_COMMAND_PRIORITY};
select_command_type(#{async := Correlation})
  when ?IS_RA_COMMAND_CORRELATION(Correlation) ->
    {async, Correlation, ?DEFAULT_RA_COMMAND_PRIORITY};
select_command_type(#{async := Priority})
  when ?IS_RA_COMMAND_PRIORITY(Priority) ->
    {async, ?DEFAULT_RA_COMMAND_CORRELATION, Priority};
select_command_type(#{async := {Correlation, Priority}})
  when ?IS_RA_COMMAND_CORRELATION(Correlation) andalso
       ?IS_RA_COMMAND_PRIORITY(Priority) ->
    {async, Correlation, Priority}.

-spec process_query(StoreId, QueryFun, Options) -> Ret when
      StoreId :: khepri:store_id(),
      QueryFun :: query_fun(),
      Options :: khepri:query_options(),
      Ret :: any().
%% @doc Processes a query on the local Ra server.
%%
%% The `QueryFun' function takes the machine state as an argument and can
%% return anything. However, the machine state is never modified. The query
%% does not go through the Ra log and is not replicated.
%%
%% The `QueryFun' function is executed from a process on the local Ra member.
%%
%% @param StoreId the name of the Ra cluster.
%%
%% @returns the result of the query or an "error" tuple.
%%
%% @private

process_query(
  StoreId, QueryFun,
  #{condition := {applied, {TargetIndex, TargetTerm}}} = Options)
  when is_integer(TargetIndex) andalso TargetIndex >= 0 andalso
       is_integer(TargetTerm) andalso TargetTerm >= 0 ->
    %% `condition' takes precedence over `favor'.
    Options1 = maps:remove(favor, Options),
    process_query1(StoreId, QueryFun, Options1);
process_query(_StoreId, _QueryFun, #{condition := Condition}) ->
    ?khepri_misuse(invalid_query_condition, #{condition => Condition});
process_query(StoreId, QueryFun, Options) ->
    Favor = maps:get(favor, Options, low_latency),
    case Favor of
        low_latency ->
            process_query1(StoreId, QueryFun, Options);
        consistency ->
            case add_applied_condition(StoreId, Options) of
                {ok, Options1} ->
                    process_query1(StoreId, QueryFun, Options1);
                {error, _} = Error ->
                    Error
            end
    end.

process_query1(StoreId, QueryFun, Options) ->
    sending_query_locally(StoreId),
    LocalServerId = {StoreId, node()},
    Timeout = get_timeout(Options),
    try
        Ret = ra:aux_command(
                LocalServerId, {query, QueryFun, Options}, Timeout),
        ?raise_exception_if_any(Ret)
    catch
        exit:{noproc, _} ->
            {error, noproc};
        exit:{timeout, _} ->
            {error, timeout}
    end.

-spec add_applied_condition(StoreId, Options) -> NewOptions when
      StoreId :: khepri:store_id(),
      Options :: khepri:query_options(),
      NewOptions :: khepri:ok(khepri:query_options()) | khepri:error().
%% @private

add_applied_condition(StoreId, Options) ->
    Timeout = get_timeout(Options),
    add_applied_condition1(StoreId, Options, Timeout).

add_applied_condition1(StoreId, Options, Timeout) ->
    %% The `applied' condition permits that a query is only evaluated after
    %% the given index is applied on the local node. This is useful to enforce
    %% the order of operations between updates and queries. We have to follow
    %% several steps to prepare that condition.
    %%
    %% If the last message from the calling process to the local Ra server was
    %% an async command or if it never sent a command yet, we first send an
    %% arbitrary query to the local Ra server. This is to make sure that
    %% previously submitted pipelined commands were processed by that server.
    %%
    %% For instance, if there was a pipelined command without any correlation
    %% ID, it ensures it was forwarded to the leader. Likewise for a
    %% synchronous command without the `reply_from => local' option.
    %%
    %% We can't have this guaranty for pipelined commands with a correlation
    %% because the caller is responsible for receiving the rejection from the
    %% follower and handle the redirect to the leader.
    case can_skip_fence_preliminary_query(StoreId) of
        true ->
            add_applied_condition2(StoreId, Options, Timeout);
        false ->
            T0 = khepri_utils:start_timeout_window(Timeout),
            QueryFun = fun erlang:is_integer/1,
            sending_query_locally(StoreId),
            LocalServerId = {StoreId, node()},
            Options1 = Options#{timeout => Timeout},
            Ret = ra:local_query(LocalServerId, QueryFun, Options1),
            case Ret of
                {ok, {_RaIdxTerm, false}, _NewLeaderId} ->
                    NewTimeout = khepri_utils:end_timeout_window(Timeout, T0),
                    add_applied_condition2(StoreId, Options, NewTimeout);
                {timeout, _LeaderId} ->
                    {error, timeout};
                {error, _} = Error ->
                    Error
            end
    end.

add_applied_condition2(StoreId, Options, Timeout) ->
    %% After the previous local query or sync command if there was one, there
    %% is a great chance that the leader was cached, though not 100%
    %% guarantied.
    case ra_leaderboard:lookup_leader(StoreId) of
        LeaderId when LeaderId =/= undefined ->
            add_applied_condition3(StoreId, Options, LeaderId, Timeout);
        undefined ->
            %% If the leader is unknown, executing a preliminary query should
            %% tell us who the leader is. The leader may be unknown because an
            %% election is in progress, so we wait a bit before retrying.
            ask_fence_preliminary_query(StoreId),
            NewTimeout = khepri_utils:sleep(
                           ?TRANSIENT_ERROR_RETRY_INTERVAL, Timeout),
            case NewTimeout of
                0 ->
                    {error, timeout};
                _ ->
                    add_applied_condition1(StoreId, Options, NewTimeout)
            end
    end.

add_applied_condition3(StoreId, Options, LeaderId, Timeout) ->
    %% We query the leader to know the last index it committed in which term.
    %%
    %% We pay attention to its state because a map is still returned even if
    %% the Ra server is stopped.
    T0 = khepri_utils:start_timeout_window(Timeout),
    try ra:key_metrics(LeaderId, Timeout) of
        #{last_index := LastIndex, term := Term, state := State}
          when State =/= noproc andalso State =/= unknown ->
            NewTimeout1 = khepri_utils:end_timeout_window(Timeout, T0),

            %% Now that we know the last committed index of the leader, we can
            %% use it as a condition on a query to block its execution until
            %% the local Ra server reaches that index.
            Condition = {applied, {LastIndex, Term}},
            Options1 = Options#{condition => Condition,
                                timeout => NewTimeout1},
            {ok, Options1};
        _ ->
            timer:sleep(200),
            NewTimeout = khepri_utils:end_timeout_window(Timeout, T0),
            add_applied_condition1(StoreId, Options, NewTimeout)
    catch
        error:{erpc, timeout} ->
            {error, timeout};
        error:{erpc, noconnection} ->
            timer:sleep(200),
            NewTimeout2 = khepri_utils:end_timeout_window(Timeout, T0),
            add_applied_condition1(StoreId, Options, NewTimeout2)
    end.

-spec get_timeout(Options) -> Timeout when
      Options :: khepri:command_options() | khepri:query_options(),
      Timeout :: timeout().
%% @private

get_timeout(#{timeout := Timeout}) -> Timeout;
get_timeout(_)                     -> khepri_app:get_default_timeout().

-spec clear_cache(StoreId) -> ok when
      StoreId :: khepri:store_id().
%% @doc Clears the cached data for the given `StoreId'.
%%
%% @private

clear_cache(StoreId) ->
    clear_cached_effective_machine_version(StoreId),
    ok.

-spec sending_sync_command(RaServer) -> ok when
      RaServer :: ra:server_id().
%% @doc Records that a synchronous command is about to be sent.
%%
%% It determines if it is local or remote.

sending_sync_command({StoreId, Node}) ->
    case node() of
        Node -> sending_sync_command_locally(StoreId);
        _    -> sending_command_remotely(StoreId)
    end.

-spec sending_sync_command_locally(StoreId) -> ok when
      StoreId :: khepri:store_id().
%% @doc Records that a synchronous command is about to be sent locally.
%%
%% After that, we know we don't need a fence preliminary query.

sending_sync_command_locally(StoreId) ->
    Key = {khepri, can_skip_fence_preliminary_query, StoreId},
    _ = erlang:put(Key, true),
    ok.

-spec sending_query_locally(StoreId) -> ok when
      StoreId :: khepri:store_id().
%% @doc Records that a query is about to be executed locally.
%%
%% After that, we know we don't need a fence preliminary query.

sending_query_locally(StoreId) ->
    %% Same behavior as a local sync command.
    sending_sync_command_locally(StoreId).

-spec sending_async_command(RaServer) -> ok when
      RaServer :: ra:server_id().
%% @doc Records that a asynchronous command is about to be sent.
%%
%% It determines if it is local or remote.

sending_async_command({StoreId, Node}) ->
    case node() of
        Node -> sending_async_command_locally(StoreId);
        _    -> sending_command_remotely(StoreId)
    end.

-spec sending_async_command_locally(StoreId) -> ok when
      StoreId :: khepri:store_id().
%% @doc Records that an asynchronous command is about to be sent locally.

sending_async_command_locally(StoreId) ->
    Key = {khepri, can_skip_fence_preliminary_query, StoreId},
    _ = erlang:erase(Key),
    ok.

-spec sending_command_remotely(StoreId) -> ok when
      StoreId :: khepri:store_id().
%% @doc Records that a command is about to be sent to a remote store.

sending_command_remotely(StoreId) ->
    %% Same behavior as a local async command.
    sending_async_command_locally(StoreId).

-spec ask_fence_preliminary_query(StoreId) -> ok when
      StoreId :: khepri:store_id().
%% @doc Explicitly requests that a call to {@link
%% can_skip_fence_preliminary_query/1} returns `false'.

ask_fence_preliminary_query(StoreId) ->
    %% Same behavior as a local async command.
    sending_async_command_locally(StoreId).

-spec can_skip_fence_preliminary_query(StoreId) -> LastMsgWasSync when
      StoreId :: khepri:store_id(),
      LastMsgWasSync :: boolean().
%% @doc Indicates if the calling process sent a synchronous command or a query
%% before this call.
%%
%% The need for a preliminary query is tracked using a process dictionary
%% entry. The process dictionary is used because that property is specific to
%% a calling process. Alternatives were explored: a persistent_term was used
%% initially but it is not meant for frequent writes, and an ETS table is
%% unpracticle because if Khepri is not running on the calling process node,
%% it won't be able to create that table.
%%
%% The need is updated with calls to the `sending_*/1' functions above.
%%
%% @returns `true' if the calling process sent a synchrorous command or a query
%% to the given store before this call, `false' if the calling process never
%% sent anything to the given store, if the last message was an asynchrorous
%% command, or if the last message was sent to a remote store.

can_skip_fence_preliminary_query(StoreId) ->
    Key = {khepri, can_skip_fence_preliminary_query, StoreId},
    erlang:get(Key) =:= true.

leader_id_or_local(StoreId) ->
    ThisNode = node(),
    RaServer = khepri_cluster:node_to_member(StoreId, ThisNode),
    leader_id_or(StoreId, RaServer).

leader_id_or(StoreId, {_, _} = Default) ->
    case ra_leaderboard:lookup_leader(StoreId) of
        LeaderId when LeaderId =/= undefined -> LeaderId;
        undefined                            -> Default
    end.

%% -------------------------------------------------------------------
%% ra_machine callbacks.
%% -------------------------------------------------------------------

-spec init(InitArgs) -> State when
      InitArgs :: khepri_machine:machine_init_args(),
      State :: khepri_machine_v0:state().
%% @private

init(InitArgs) ->
    %% Initialize the state. This function always returns the oldest supported
    %% state format.
    State = khepri_machine_v0:init(InitArgs),

    InitialMacVer = 0,
    StoreId = get_store_id(State),
    cache_effective_machine_version(StoreId, InitialMacVer),

    State1 = set_init_args(State, InitArgs),

    %% Create initial "schema" if provided.
    Commands = maps:get(commands, InitArgs, []),
    State3 = lists:foldl(
               fun(Command, State2) ->
                       Meta = #{index => 0,
                                term => 0,
                                system_time => 0,
                                machine_version => InitialMacVer},
                       {S, _, _} = apply(Meta, Command, State2),
                       S
               end, State1, Commands),
    State4 = reset_metrics(State3),

    %% Just after the start, we record the timestamp just as if there was a
    %% snapshot. This is mostly to avoid that a snapshot is taken right away.
    State5 = record_snapshot_timestamp(State4),

    mark_store_as_ready(StoreId),
    State5.

init_aux(StoreId) when ?IS_KHEPRI_STORE_ID(StoreId) ->
    AuxState = khepri_machine_aux:init(StoreId),
    AuxState.

-spec handle_aux(RaState, Type, Command, AuxState, IntState) ->
    Ret when
      RaState :: ra_server:ra_state(),
      Type :: {call, ra:from()} | cast,
      Command :: any(),
      AuxState :: khepri_machine_aux:state(),
      IntState :: ra_aux:internal_state(),
      Ret :: {no_reply, NewAuxState, IntState} |
             {no_reply, NewAuxState, IntState, Effects},
      NewAuxState :: khepri_machine_aux:state(),
      Effects :: ra_machine:effects().
%% @private

handle_aux(RaState, Type, Command, AuxState, IntState) ->
    AuxState1 = khepri_machine_aux:convert(AuxState, IntState),
    do_handle_aux(RaState, Type, Command, AuxState1, IntState).

do_handle_aux(RaState, cast, eval, AuxState, IntState) ->
    AuxState1 = handle_delayed_aux_queries(AuxState, IntState),
    State = ra_aux:machine_state(IntState),

    EffectiveMacVer = ra_aux:effective_machine_version(IntState),
    CachesMembersList = does_api_comply_with(
                          cached_members_list, EffectiveMacVer),
    SideEffects1 = case CachesMembersList of
                       true when RaState =:= leader ->
                           Cluster = ra_aux:members_info(IntState),
                           Members1 = maps:fold(
                                        fun({_StoreId, Node}, _, Acc) ->
                                                [Node | Acc]
                                        end, [], Cluster),
                           Members2 = lists:sort(Members1),
                           case get_cached_members(State) of
                               Members2 ->
                                   [];
                               _ ->
                                   Command1 = (
                                     #cache_members_list{
                                        args = #cache_members_list_v1{
                                                  members = Members2}}),
                                   Command2 = compute_command_size(Command1),
                                   SideEffect1 = {append, Command2},
                                   [SideEffect1]
                           end;
                       _ ->
                           []
                   end,

    %% We specify the module in this call because a testcase uses `meck' to
    %% override the code of `needs_snapshot_to_fix_timestamp/1'.
    NeedsTimestampFix = (
      %% If the state machine version reached `snapshot_from_aux_handler', we
      %% don't need to worry about the old snapshot timestamp issue.
      not does_api_comply_with(
            snapshot_from_aux_handler,
            EffectiveMacVer)
      andalso
      khepri_machine:needs_snapshot_to_fix_timestamp(State)),
    SideEffects2 = case NeedsTimestampFix of
                       true ->
                           request_snapshot_to_fix_timestamp(
                             State, SideEffects1);
                       false ->
                           SideEffects1
                   end,

    {no_reply, AuxState1, IntState, SideEffects2};
do_handle_aux(
  _RaState, {call, From},
  {query, _QueryFun, _Options} = AuxQuery,
  AuxState, IntState) ->
    AuxState1 = perform_or_delay_aux_query(From, AuxQuery, AuxState, IntState),
    AuxState2 = handle_delayed_aux_queries(AuxState1, IntState),
    {no_reply, AuxState2, IntState};
do_handle_aux(
  _RaState, cast,
  #trigger_projection{path = Path,
                      old_props = OldProps,
                      new_props = NewProps,
                      projection = Projection},
  AuxState, IntState) ->
    AuxState1 = handle_delayed_aux_queries(AuxState, IntState),

    khepri_projection:trigger(Projection, Path, OldProps, NewProps),
    {no_reply, AuxState1, IntState};
do_handle_aux(
  _RaState, cast, restore_projections, AuxState, IntState) ->
    AuxState1 = handle_delayed_aux_queries(AuxState, IntState),

    State = ra_aux:machine_state(IntState),
    Tree = get_tree(State),
    ProjectionTree = get_projections(State),
    khepri_pattern_tree:foreach(
      ProjectionTree,
      fun(PathPattern, Projections) ->
              [restore_projection(Projection, Tree, PathPattern) ||
               Projection <- Projections]
      end),
    {no_reply, AuxState1, IntState};
do_handle_aux(
  _RaState, cast, cache_effective_machine_version, AuxState, IntState) ->
    StoreId = khepri_machine_aux:get_store_id(AuxState),
    EffectiveMacVer = ra_aux:effective_machine_version(IntState),
    cache_effective_machine_version(StoreId, EffectiveMacVer),

    AuxState1 = handle_delayed_aux_queries(AuxState, IntState),

    {no_reply, AuxState1, IntState};
do_handle_aux(
  _RaState, cast, mark_store_as_ready, AuxState, IntState) ->
    StoreId = khepri_machine_aux:get_store_id(AuxState),
    mark_store_as_ready(StoreId),

    AuxState1 = handle_delayed_aux_queries(AuxState, IntState),

    {no_reply, AuxState1, IntState};
do_handle_aux(
  _RaState, cast,
  #restore_projection{projection = Projection, pattern = PathPattern},
  AuxState, IntState) ->
    AuxState1 = handle_delayed_aux_queries(AuxState, IntState),

    State = ra_aux:machine_state(IntState),
    Tree = get_tree(State),
    ok = restore_projection(Projection, Tree, PathPattern),
    {no_reply, AuxState1, IntState};
do_handle_aux(leader, cast, tick, AuxState, IntState) ->
    AuxState1 = handle_delayed_aux_queries(AuxState, IntState),
    SideEffects0 = [],
    SideEffects1 = handle_irrelevant_triggers(
                     AuxState1, IntState, SideEffects0),
    {AuxState2, SideEffects2} = handle_down_procs(
                                  AuxState1, IntState, SideEffects1),
    SideEffects3 = handle_expired_dedups(AuxState2, IntState, SideEffects2),

    {no_reply, AuxState2, IntState, SideEffects3};
do_handle_aux(
  RaState, cast,
  {handle_triggered_actions, TriggeredActions},
  AuxState, IntState) ->
    AuxState1 = handle_delayed_aux_queries(AuxState, IntState),

    StoreId = khepri_machine_aux:get_store_id(AuxState1),
    Cluster = ra_aux:members_info(IntState),
    TriggeredActions1 = lists:filter(
                          fun
                              (#triggered_v2{where = all_members}) ->
                                  true;
                              (#triggered_v2{where = {member, MemberNode}}) ->
                                  %% If the target member is not a cluster
                                  %% member, we run the trigger on the leader.
                                  MemberNode =:= node() orelse
                                  (RaState =:= leader andalso
                                   begin
                                       Member = {StoreId, MemberNode},
                                       IsMember = maps:is_key(Member, Cluster),
                                       not IsMember
                                   end);
                              (#triggered_v2{where = Where}) ->
                                  ?assertNotEqual(all_members, Where),
                                  false
                          end, TriggeredActions),
    khepri_event_handler:handle_triggered_actions(StoreId, TriggeredActions1),
    {no_reply, AuxState1, IntState};
do_handle_aux(
  _RaState, cast,
  {down, Pid, Reason},
  AuxState, IntState) ->
    AuxState1 = handle_delayed_aux_queries(AuxState, IntState),

    MaybeDownProcs = khepri_machine_aux:get_maybe_down_procs(AuxState1),
    case MaybeDownProcs of
        #{Pid := _} ->
            MaybeDownProcs1 = maps:remove(Pid, MaybeDownProcs),
            AuxState2 = khepri_machine_aux:set_maybe_down_procs(
                          AuxState1, MaybeDownProcs1),
            Command = {really_down, Pid, Reason},
            SideEffect = [{append, Command}],
            {no_reply, AuxState2, IntState, [SideEffect]};
        _ ->
            StoreId = khepri_machine_aux:get_store_id(AuxState1),
            Node = node(Pid),
            PossibleMember = {StoreId, Node},
            Cluster = ra_aux:members_info(IntState),
            IsMember = maps:is_key(PossibleMember, Cluster),
            case IsMember of
                true ->
                    MaybeDownProcs1 = MaybeDownProcs#{Pid => Reason},
                    AuxState2 = khepri_machine_aux:set_maybe_down_procs(
                                  AuxState1, MaybeDownProcs1),
                    SideEffect = [{monitor, node, Node}],
                    {no_reply, AuxState2, IntState, [SideEffect]};
                false ->
                    Command = {really_down, Pid, Reason},
                    SideEffect = [{append, Command}],
                    {no_reply, AuxState1, IntState, [SideEffect]}
            end
    end;
do_handle_aux(
  _RaState, cast,
  {bump_unreleased_command_footprint, CommandSize},
  AuxState, IntState) ->
    AuxState1 = handle_delayed_aux_queries(AuxState, IntState),
    AuxState2 = khepri_machine_aux:bump_unreleased_command_footprint(
                  AuxState1, CommandSize),
    {AuxState3, SideEffects} = maybe_request_snapshot_from_aux(
                                 AuxState2, IntState, []),
    {no_reply, AuxState3, IntState, SideEffects};
do_handle_aux(
  _RaState, cast,
  {request_snapshot, Reason},
  AuxState, IntState) ->
    AuxState1 = handle_delayed_aux_queries(AuxState, IntState),
    Now = take_snaspshot_timestamp(),
    {AuxState2, SideEffects} = release_cursor_from_aux(
                                 AuxState1, IntState, [], Now, Reason),
    {no_reply, AuxState2, IntState, SideEffects};
do_handle_aux(_RaState, _Type, _Command, AuxState, IntState) ->
    AuxState1 = handle_delayed_aux_queries(AuxState, IntState),
    {no_reply, AuxState1, IntState}.

-spec perform_or_delay_aux_query(From, AuxQuery, AuxState, IntState) ->
    NewAuxState when
      From :: gen_statem:from(),
      AuxQuery :: aux_query(),
      AuxState :: khepri_machine_aux:state(),
      IntState :: ra_aux:internal_state(),
      NewAuxState :: khepri_machine_aux:state().
%% @private

perform_or_delay_aux_query(
  From, {query, _QueryFun, Options} = AuxQuery, AuxState, IntState) ->
    Condition = maps:get(condition, Options, none),
    perform_or_delay_aux_query1(From, AuxQuery, Condition, AuxState, IntState).

-spec perform_or_delay_aux_query1(
        From, AuxQuery, Condition, AuxState, IntState) -> NewAuxState when
      From :: gen_statem:from(),
      AuxQuery :: aux_query(),
      Condition :: ra:query_condition() | none,
      AuxState :: khepri_machine_aux:state(),
      IntState :: ra_aux:internal_state(),
      NewAuxState :: khepri_machine_aux:state().
%% @private

perform_or_delay_aux_query1(
  From, AuxQuery, {applied, {TargetIndex, TargetTerm}}, AuxState, _IntState) ->
    %% `{applied, {TargetIndex, TargetTerm}}' condition: the aux query is
    %% delayed until the last applied Raft term and index is greater than or
    %% equal to `TargetTerm' and `TargetIndex'.
    Key = {TargetTerm, TargetIndex, From},
    DelayedAuxQueries = khepri_machine_aux:get_delayed_aux_queries(AuxState),
    DelayedAuxQueries1 = gb_trees:insert(Key, AuxQuery, DelayedAuxQueries),
    AuxState1 = khepri_machine_aux:set_delayed_aux_queries(
                  AuxState, DelayedAuxQueries1),
    AuxState1;
perform_or_delay_aux_query1(
  From, AuxQuery, none, AuxState, IntState) ->
    %% No condition: the aux query is evaluated immediately.
    Meta = get_meta_from_aux_internal_state(IntState),
    Meta1 = Meta#{from => From},
    State = ra_aux:machine_state(IntState),
    perform_aux_query(Meta1, AuxQuery, State),
    AuxState.

handle_delayed_aux_queries(AuxState, IntState) ->
    DelayedAuxQueries = khepri_machine_aux:get_delayed_aux_queries(AuxState),
    case gb_trees:is_empty(DelayedAuxQueries) of
        true ->
            AuxState;
        false ->
            Meta = get_meta_from_aux_internal_state(IntState),
            State = ra_aux:machine_state(IntState),
            DelayedAuxQueries1 = perform_ready_aux_queries(
                                   Meta, DelayedAuxQueries, State),
            AuxState1 = khepri_machine_aux:set_delayed_aux_queries(
                          AuxState, DelayedAuxQueries1),
            AuxState1
    end.

%% The queries whose condition is met form a prefix of the tree sorted by
%% term and index, so the scan stops at the first query that must wait.
%%
%% FIXME: With the switch from a list to a `gb_trees()' structure to sort aux
%% queries by their target term and index in rabbitmq/khepri#461, the function
%% below became specific to the `{applied, {Index, Term}}' condition, and the
%% structure doesn't contain the condition anymore. We will need to change the
%% code again if/when we introduce another condition type.
perform_ready_aux_queries(
  #{index := Index, term := Term} = Meta, DelayedAuxQueries, State) ->
    case gb_trees:is_empty(DelayedAuxQueries) of
        true ->
            DelayedAuxQueries;
        false ->
            case gb_trees:take_smallest(DelayedAuxQueries) of
                {{TargetTerm, TargetIndex, From}, AuxQuery, Rest}
                  when Term > TargetTerm orelse
                       (Term =:= TargetTerm andalso Index >= TargetIndex) ->
                    Meta1 = Meta#{from => From},
                    perform_aux_query(Meta1, AuxQuery, State),
                    perform_ready_aux_queries(Meta, Rest, State);
                _ ->
                    DelayedAuxQueries
            end
    end.

-spec get_meta_from_aux_internal_state(IntState) -> Meta when
      IntState :: ra_aux:internal_state(),
      Meta :: ra_machine:command_meta_data().
%% @private

get_meta_from_aux_internal_state(IntState) ->
    #{system_time => erlang:system_time(millisecond),
      index => ra_aux:last_applied(IntState),
      term => ra_aux:current_term(IntState),
      machine_version => ra_aux:effective_machine_version(IntState)}.

perform_aux_query(
  #{from := From} = Meta,
  {query, QueryFun, _Options}, State) ->
    {arity, Arity} = erlang:fun_info(QueryFun, arity),
    Ret = case Arity of
              1 -> QueryFun(State);
              2 -> QueryFun(Meta, State)
          end,
    gen_statem:reply(From, Ret).

handle_expired_dedups(AuxState, IntState, SideEffects) ->
    %% Expiring dedups in the tick handler is only available on versions 2
    %% and greater. In versions 0 and 1, expiration of dedups is done in
    %% `drop_expired_dedups/2'. This proved to be quite expensive when handling
    %% a very large batch of transactions at once, so this expiration step was
    %% moved to the `tick' handler in version 2.
    case ra_aux:effective_machine_version(IntState) of
        EffectiveMacVer
          when EffectiveMacVer >= ?API_BEHAV_MACVER(expire_dedups_from_tick) ->
            StoreId = khepri_machine_aux:get_store_id(AuxState),
            State = ra_aux:machine_state(IntState),
            Timestamp = erlang:system_time(millisecond),
            Dedups = get_dedups(State),
            RefsToDrop = maps:fold(
                           fun(CommandRef, {_Reply, Expiry}, Acc) ->
                                   case Expiry =< Timestamp of
                                       true ->
                                           [CommandRef | Acc];
                                       false ->
                                           Acc
                                   end
                           end, [], Dedups),
            case RefsToDrop of
                [] ->
                    SideEffects;
                _ ->
                    UseUniformCommands = does_api_comply_with(
                                           uniform_commands,
                                           StoreId),
                    DropDedups = case UseUniformCommands of
                                     true ->
                                         CommandArgs = (
                                           #drop_dedups_v1{
                                              refs = RefsToDrop}),
                                         #drop_dedups_v{
                                            args = CommandArgs};
                                     false ->
                                         #drop_dedups{
                                            refs = RefsToDrop}
                                 end,
                    [{append, DropDedups} | SideEffects]
            end;
        _ ->
            SideEffects
    end.

handle_irrelevant_triggers(AuxState, IntState, SideEffects) ->
    %% Now that we can run triggers on followers, we need to verify if they
    %% are still in the cluster at the time of execution. If they are not in
    %% the cluster anymore, we can remove the non-acked emitted triggers from
    %% the machine state because they won't be acked.
    StoreId = khepri_machine_aux:get_store_id(AuxState),
    Cluster = ra_aux:members_info(IntState),
    State = ra_aux:machine_state(IntState),
    EmittedTriggers = get_emitted_triggers(State),
    CancelledTriggers = lists:filter(
                          fun
                              (#triggered_v2{where = {member, Node}}) ->
                                  PossibleMember = {StoreId, Node},
                                  not maps:is_key(PossibleMember, Cluster);
                              (_) ->
                                  false
                          end, EmittedTriggers),
    case CancelledTriggers of
        [] ->
            SideEffects;
        _ ->
            Command = #ack_triggered_v{
                         args = #ack_triggered_v1{
                                   triggered = CancelledTriggers}},
            SideEffect = {append, Command},
            [SideEffect | SideEffects]
    end.

handle_down_procs(AuxState, IntState, SideEffects) ->
    %% In `maybe_down_procs', we have processes that run on a member of the
    %% cluster and we are waiting for that node to come back up to monitor
    %% these processes again (they are referenced by triggers and/or
    %% `keep_while' conditions).
    %%
    %% However, the member might have been removed from the cluster after
    %% going down. Therefore, we need to verify on a regular basis if this
    %% node is still part of the cluster. If that's not the case anymore, we
    %% can consider these processes as dead, because it's unlikely that the
    %% node will come back up.
    StoreId = khepri_machine_aux:get_store_id(AuxState),
    MaybeDownProcs = khepri_machine_aux:get_maybe_down_procs(AuxState),
    Cluster = ra_aux:members_info(IntState),
    {MaybeDownProcs1,
     SideEffects1} = maps:fold(
                       fun(Pid, Reason, {MD, SE} = Acc) ->
                               Node = node(Pid),
                               PossibleMember = {StoreId, Node},
                               case maps:is_key(PossibleMember, Cluster) of
                                   true ->
                                       Acc;
                                   false ->
                                       %% The node was removed from the
                                       %% cluster. Consider this process to be
                                       %% gone.
                                       Command2 = {really_down, Pid, Reason},
                                       SideEffect = {append, Command2},
                                       MD1 = maps:remove(Pid, MD),
                                       SE1 = [SideEffect | SE],
                                       {MD1, SE1}
                               end
                       end, {MaybeDownProcs, SideEffects}, MaybeDownProcs),
    AuxState1 = khepri_machine_aux:set_maybe_down_procs(
                  AuxState, MaybeDownProcs1),
    {AuxState1, SideEffects1}.

restore_projection(Projection, Tree, PathPattern) ->
    _ = khepri_projection:init(Projection),
    TreeOptions = #{props_to_return => ?PROJECTION_PROPS_TO_RETURN,
                    include_root_props => true},
    Fun = fun(Path, Props, Acc) ->
                  khepri_projection:trigger(Projection, Path, #{}, Props),
                  Acc
          end,
    case khepri_tree:fold(Tree, PathPattern, Fun, ok, TreeOptions) of
        {ok, ok} ->
            ok;
        Error ->
            ?LOG_DEBUG(
               "Failed to recover projection ~s due to an error: ~p",
               [khepri_projection:name(Projection), Error],
               #{domain => [khepri, ra_machine]}),
            ok
    end.

-spec apply(Meta, Command, State) -> {State, Ret, SideEffects} when
      Meta :: ra_machine:command_meta_data(),
      Command :: command() | old_command() | ra_machine:builtin_command(),
      State :: state(),
      Ret :: any(),
      SideEffects :: ra_machine:effects().
%% @private

apply(
  #{machine_version := MacVer} = Meta,
  Command,
  State) ->
    try
        pre_apply(Meta, Command, State)
    catch
        Class:Reason:Stacktrace ->
            StoreId = get_store_id(State),
            Msg = io_lib:format(
                    "State machine crash while applying a command~n"
                    "  StoreId: ~s~n"
                    "  Machine version: ~b~n"
                    "  Command:~n"
                    "    ~p~n"
                    "  Crash:~n"
                    "    ~ts",
                    [StoreId, MacVer, Command,
                     khepri_utils:format_exception(
                       Class, Reason, Stacktrace,
                       #{column => 4})]),
            ?LOG_ALERT(Msg, [], #{domain => [khepri, ra_machine]}),
            erlang:raise(Class, Reason, Stacktrace)
    end.

-spec pre_apply(Meta, Command, State) -> {State, Ret, SideEffects} when
      Meta :: ra_machine:command_meta_data(),
      Command :: command() | old_command() | ra_machine:builtin_command(),
      State :: state(),
      Ret :: any(),
      SideEffects :: ra_machine:effects().
%% @private

pre_apply(Meta, Command, State) ->
    handle_dedup(Meta, Command, State).

handle_dedup(
  #{machine_version := MacVer} = Meta,
  Command,
  State)
  when MacVer >= ?API_BEHAV_MACVER(uniform_commands) andalso
       not is_record(Command, dedup) ->
    case get_command_common_args(Command) of
        #common_v1{dedup_ref = undefined, dedup_expiry = undefined} ->
            do_apply(Meta, Command, State);
        #common_v1{dedup_ref = CommandRef, dedup_expiry = Expiry} ->
            handle_dedup1(Meta, Command, CommandRef, Expiry, State);
        none ->
            do_apply(Meta, Command, State);
        undefined ->
            handle_unknown_command(Meta, Command, State)
    end;
handle_dedup(
  #{machine_version := MacVer} = Meta,
  #dedup{ref = CommandRef, expiry = Expiry, command = Command},
  State)
  when MacVer >= ?API_BEHAV_MACVER(dedup_protection) ->
    handle_dedup1(Meta, Command, CommandRef, Expiry, State);
handle_dedup(
  Meta,
  Command,
  State) ->
    do_apply(Meta, Command, State).

handle_dedup1(Meta, Command, CommandRef, Expiry, State)
  when is_reference(CommandRef) andalso
       is_integer(Expiry) ->
    Dedups = get_dedups(State),
    case Dedups of
        #{CommandRef := {Reply, _Expiry}} ->
            Ret = {State, Reply},
            post_apply(Ret, Meta, Command);
        _ ->
            {State1, Reply, SideEffects} = do_apply(Meta, Command, State),
            Dedups1 = Dedups#{CommandRef => {Reply, Expiry}},
            State2 = set_dedups(State1, Dedups1),
            {State2, Reply, SideEffects}
    end.

-spec do_apply(Meta, Command, State) -> {State, Ret, SideEffects} when
      Meta :: ra_machine:command_meta_data(),
      Command :: command() | old_command() | ra_machine:builtin_command(),
      State :: state(),
      Ret :: any(),
      SideEffects :: ra_machine:effects().
%% @private

do_apply(
  Meta,
  #put_v{args = #put_v1{path = PathPattern,
                        payload = Payload,
                        put_options = PutOptions,
                        tree_options = TreeOptions}} = Command,
  State) ->
    Ret1 = insert_or_update_node(
             State, PathPattern, Payload, PutOptions, TreeOptions, []),

    %% If the operation was a success and the caller set a `keep_while'
    %% condition on the inserted/updated tree node, we add the side effects
    %% required by this condition, if any. For example, if the `keep_while'
    %% condition is a PID, we need to monitor it.
    Ret2 = case Ret1 of
               {State1, {ok, _} = Result, SideEffects} ->
                   case PutOptions of
                       #{keep_while := KeepWhile} ->
                           SideEffects1 = keep_while_to_side_effects(
                                            KeepWhile, SideEffects),
                           {State1, Result, SideEffects1};
                       _ ->
                           Ret1
                   end;
               _ ->
                   Ret1
           end,
    post_apply(Ret2, Meta, Command);
do_apply(
  Meta,
  #delete_v{args = #delete_v1{path = PathPattern,
                              tree_options = TreeOptions}} = Command,
  State) ->
    Ret = delete_matching_nodes(State, PathPattern, TreeOptions, []),
    post_apply(Ret, Meta, Command);
do_apply(
  Meta,
  #tx_v{args = #tx_v1{'fun' = StandaloneFunOrPath,
                      args = Args}} = Command,
  State) ->
    Ret = execute_tx(State, StandaloneFunOrPath, Args, true, Meta),
    post_apply(Ret, Meta, Command);
do_apply(
  Meta,
  #register_trigger_v{
     args = #register_trigger_v1{id = TriggerId,
                                 event_filter = EventFilter,
                                 action = Action,
                                 options = Options}} = Command,
  State) ->
    #{machine_version := MacVer} = Meta,
    Triggers = get_triggers(State),
    EventFilter1 = normalize_event_filter(EventFilter),
    Where = maps:get(where, Options, leader),
    Trigger = case does_api_comply_with(extended_trigger, MacVer) of
                  true ->
                      #{event_filter => EventFilter1,
                        action => Action,
                        where => Where};
                  false ->
                      %% The machine does not comply with the extended
                      %% trigger yet: the trigger is stored in its old
                      %% format, because the state can be sent as a snapshot
                      %% to a Ra member that still runs the old state
                      %% machine. The old format only expresses a stored
                      %% procedure executed on the leader when a tree node
                      %% changes.
                      ?assertMatch(#evf_tree{}, EventFilter1),
                      ?assertMatch({sproc, _}, Action),
                      ?assertEqual(leader, Where),
                      {sproc, StoredProcPath} = Action,
                      #{event_filter => EventFilter1,
                        sproc => StoredProcPath}
              end,
    Triggers1 = Triggers#{TriggerId => Trigger},
    State1 = set_triggers(State, Triggers1),
    SideEffects = event_filter_to_side_effect(EventFilter, []),
    Ret = {State1, ok, SideEffects},
    post_apply(Ret, Meta, Command);
do_apply(
  Meta,
  #ack_triggered_v{
     args = #ack_triggered_v1{triggered = ProcessedTriggers}} = Command,
  State) ->
    EmittedTriggers = get_emitted_triggers(State),
    EmittedTriggers1 = EmittedTriggers -- ProcessedTriggers,
    State1 = set_emitted_triggers(State, EmittedTriggers1),
    Ret = {State1, ok},
    post_apply(Ret, Meta, Command);
do_apply(
  Meta,
  #register_projection_v{
     args = #register_projection_v1{pattern = PathPattern,
                                    projection = Projection}} = Command,
  State) ->
    ProjectionName = khepri_projection:name(Projection),
    ProjectionTree = get_projections(State),
    case has_projection(ProjectionTree, ProjectionName) of
        true ->
            Info = #{name => ProjectionName},
            Reason = ?khepri_error(projection_already_exists, Info),
            Reply = {error, Reason},
            Ret = {State, Reply},
            post_apply(Ret, Meta, Command);
        false ->
            ProjectionTree1 = khepri_pattern_tree:update(
                                ProjectionTree,
                                PathPattern,
                                fun (?NO_PAYLOAD) ->
                                        [Projection];
                                    (Projections) ->
                                        [Projection | Projections]
                                end),
            %% The new projection has been registered so the cached compiled
            %% projection tree needs to be erased.
            clear_compiled_projection_tree(),
            State1 = set_projections(State, ProjectionTree1),
            AuxEffect = #restore_projection{projection = Projection,
                                            pattern = PathPattern},
            Effects = [{aux, AuxEffect}],
            Ret = {State1, ok, Effects},
            post_apply(Ret, Meta, Command)
    end;
do_apply(
  Meta,
  #unregister_projections_v{
     args = #unregister_projections_v1{names = Names}} = Command,
  State) ->
    RemoveProjection = case Names of
                           all ->
                               fun(_Name) -> true end;
                           _ when is_list(Names) ->
                               Names1 = sets:from_list(Names, [{version, 2}]),
                               fun(Name) -> sets:is_element(Name, Names1) end
                       end,
    ProjectionTree = get_projections(State),
    {ProjectionTree1, RemovedProjectionsMap} =
    khepri_pattern_tree:map_fold(
      fun(Pattern, Projections, Acc) ->
              {RemovedProjections, Projections1} =
              lists:partition(
                fun(Projection) ->
                        Name = khepri_projection:name(Projection),
                        RemoveProjection(Name)
                end, Projections),
              Acc2 = lists:foldl(
                       fun(Projection, Acc1) ->
                               Name = khepri_projection:name(Projection),
                               _ = khepri_projection:delete(Projection),
                               Acc1#{Name => Pattern}
                       end, Acc, RemovedProjections),
              Projections2 = case Projections1 of
                                 [] ->
                                     ?NO_PAYLOAD;
                                 _ ->
                                     Projections1
                             end,
              {Projections2, Acc2}
      end, #{}, ProjectionTree),
    State1 = set_projections(State, ProjectionTree1),
    clear_compiled_projection_tree(),
    Reply = {ok, RemovedProjectionsMap},
    Ret = {State1, Reply},
    post_apply(Ret, Meta, Command);
do_apply(
  #{machine_version := MacVer} = Meta,
  #dedup_ack_v{args = #dedup_ack_v1{ref = CommandRef}} = Command,
  State)
  when is_reference(CommandRef) andalso
       MacVer >= ?API_BEHAV_MACVER(dedup_protection) ->
    Dedups = get_dedups(State),
    State1 = case Dedups of
                 #{CommandRef := _} ->
                     Dedups1 = maps:remove(CommandRef, Dedups),
                     set_dedups(State, Dedups1);
                 _ ->
                     State
             end,
    Ret = {State1, ok},
    post_apply(Ret, Meta, Command);
do_apply(
  #{machine_version := MacVer} = Meta,
  #drop_dedups_v{args = #drop_dedups_v1{refs = RefsToDrop}} = Command,
  State) when MacVer >= ?API_BEHAV_MACVER(expire_dedups_from_tick) ->
    %% `#drop_dedups*{}' is emitted by the `handle_aux/5' clause for the `tick'
    %% effect to periodically drop dedups that have expired. This expiration
    %% was originally done in `post_apply/2' via `drop_expired_dedups/2' until
    %% machine version 2. Note that `drop_expired_dedups/2' is used until a
    %% cluster reaches an effective machine version of 2 or higher.
    Dedups = get_dedups(State),
    Dedups1 = maps:without(RefsToDrop, Dedups),
    State1 = set_dedups(State, Dedups1),
    Ret = {State1, ok},
    post_apply(Ret, Meta, Command);
do_apply(
  #{machine_version := MacVer,
    index := RaftIndex} = Meta,
  #request_snapshot{args = #request_snapshot_v1{reason = Reason}} = Command,
  State) when MacVer >= ?API_BEHAV_MACVER(request_snapshot) ->
    Ret = case does_api_comply_with(snapshot_from_aux_handler, MacVer) of
              true ->
                  SideEffects = [{aux, {request_snapshot, Reason}}],
                  {State, ok, SideEffects};
              false ->
                  {State1, SideEffects} = release_cursor_from_machine(
                                            State, RaftIndex, Reason, []),
                  {State1, ok, SideEffects}
          end,
    post_apply(Ret, Meta, Command);
do_apply(
  #{machine_version := MacVer} = Meta,
  #cache_members_list{
     args = #cache_members_list_v1{members = Members}} = Command,
  State) when MacVer >= ?API_BEHAV_MACVER(cached_members_list) ->
    %% `#cached_members_list{}' is emitted by the `handle_aux/5' clause for
    %% the `eval' effect to periodically update our internal copy of the
    %% cluster member nodenames list.
    State1 = set_cached_members(State, Members),
    Ret = {State1, ok},
    post_apply(Ret, Meta, Command);
do_apply(Meta, {machine_version, OldMacVer, NewMacVer} = Command, OldState) ->
    NewState = convert_state(OldState, OldMacVer, NewMacVer),
    Ret = {NewState, ok},

    %% We cache the effective machine version for fast query from any
    %% processes. This is useful because this machine version is used to
    %% determine what a user of Khepri can or cannot do.
    StoreId = get_store_id(NewState),
    cache_effective_machine_version(StoreId, NewMacVer),
    post_apply(Ret, Meta, Command);
do_apply(Meta, {down,  _Pid, noconnection} = Command, State) ->
    %% We lost the connection to the node that hosted the monitored `Pid'.
    %%
    %% The handling is made in an aux handler because we need to access the
    %% list of cluster members to check if that node is part of the cluster or
    %% not.
    %%
    %% This allows to distinguish two cases:
    %%   1. The node is a cluster member. We need to monitor the node to be
    %%      notified when it comes back online. At which point, we can monitor
    %%      `Pid' again. We also pay attention to nodes being removed from the
    %%      cluster. If that node is removed, we consider the process to be
    %%      gone. What's next is like the initial monitoring.
    %%
    %%   2. The node is not a cluster member. We just consider that the node
    %%      and thus the process are gone forever. We don't try to manage a
    %%      timer to let a chance to come back to that node.
    AuxEffect = Command,
    SideEffects = [{aux, AuxEffect}],
    Ret = {State, ok, SideEffects},
    post_apply(Ret, Meta, Command);
do_apply(Meta, {Down,  Pid, Reason} = Command, State)
  when Down =:= down orelse Down =:= really_down ->
    %% Handle keep_while conditions. We lookup tree nodes watching this exited
    %% process and delete them.
    KeepWhileConds = get_keep_while_conds(State),
    TreeOptions = #{},
    {State1, SideEffects1} = (
               maps:fold(
                 fun
                     (Watcher, KeepWhile, {S, SE})
                       when is_pid(KeepWhile) andalso
                            KeepWhile =:= Pid ->
                         %% The process associated with this path
                         %% exited. Therefore, we delete the
                         %% corresponding tree node.
                         %%
                         %% We ignore the result here, because there is
                         %% no explicit caller and no-one to return to.
                         {S1, _R, SE1} = delete_matching_nodes(
                                           S, Watcher, TreeOptions, SE),
                         {S1, SE1};
                     (_Watcher, _KeepWhile, Acc) ->
                         Acc
                 end, {State, []}, KeepWhileConds)),

    %% Handle triggers. We lookup triggers watching this exited process and add
    %% the side effects to execute the corresponding actions.
    Event = #ev_process{pid = Pid, change = {'DOWN', Reason}},
    {State2, SideEffects2} = add_trigger_side_effects(
                               State, State1, [Event], SideEffects1),
    Ret = {State2, Meta, SideEffects2},
    post_apply(Ret, Meta, Command);
do_apply(Meta, {nodeup, Node} = Command, State) ->
    %% We can stop monitoring this node. If we get a `noconnection' from a
    %% process again, we'll monitor it again.
    SideEffects1 = [{demonitor, node, Node}],

    %% We need to restore monitoring of processes that are hosted on that
    %% specific node. This will tell us if the process are still there are
    %% gone.
    KeepWhileConds = get_keep_while_conds(State),
    SideEffects2 = maps:fold(
                     fun
                         (_Watcher, KeepWhile, SE)
                           when is_pid(KeepWhile) andalso
                                node(KeepWhile) =:= Node ->
                             keep_while_to_side_effects(KeepWhile, SE);
                         (_Watcher, _KeepWhile, SE) ->
                             SE
                     end, SideEffects1, KeepWhileConds),

    Triggers = get_triggers(State),
    SideEffects3 = maps:fold(
                     fun
                         (_TriggerId,
                          #{event_filter :=
                            #evf_process{pid = Pid} = EventFilter},
                          SE) when node(Pid) =:= Node ->
                             event_filter_to_side_effect(EventFilter, SE);
                         (_TriggerId, _Trigger, SE) ->
                             SE
                     end, SideEffects2, Triggers),
    Ret = {State, Meta, SideEffects3},
    post_apply(Ret, Meta, Command);
do_apply(Meta, {nodedown, _Node} = Command, State) ->
    Ret = {State, Meta},
    post_apply(Ret, Meta, Command);
do_apply(Meta, NonVersionedCommand, State)
  when is_record(NonVersionedCommand, put) orelse
       is_record(NonVersionedCommand, delete) orelse
       is_record(NonVersionedCommand, tx) orelse
       is_record(NonVersionedCommand, register_trigger) orelse
       is_record(NonVersionedCommand, ack_triggered) orelse
       is_record(NonVersionedCommand, register_projection) orelse
       is_record(NonVersionedCommand, unregister_projection) orelse
       is_record(NonVersionedCommand, unregister_projections) orelse
       is_record(NonVersionedCommand, dedup_ack) orelse
       is_record(NonVersionedCommand, drop_dedups) ->
    Command = convert_to_uniform_command(NonVersionedCommand),
    do_apply(Meta, Command, State);
do_apply(Meta, UnknownCommand, State) ->
    handle_unknown_command(Meta, UnknownCommand, State).

handle_unknown_command(
  #{machine_version := MacVer} = Meta,
  UnknownCommand,
  State) ->
    Error = ?khepri_exception(
               unknown_khepri_state_machine_command,
               #{command => UnknownCommand,
                 machine_version => MacVer}),
    Reply = {error, Error},
    SideEffects = [{mod_call, logger, error,
                    ["Unknown Khepri state machine command with machine "
                     "version ~b:~n~p",
                     [MacVer, UnknownCommand],
                     #{domain => [khepri, ra_machine],
                       mfa => {?MODULE, ?FUNCTION_NAME, ?FUNCTION_ARITY},
                       file => ?FILE,
                       line => ?LINE}]}],
    Ret = {State, Reply, SideEffects},
    post_apply(Ret, Meta, UnknownCommand).

-spec convert_to_uniform_command(Command) -> NewCommand when
      Command :: khepri_machine:command() |
                 khepri_machine:old_command(),
      NewCommand :: khepri_machine:command().

convert_to_uniform_command(
  #put{path = PathPattern,
       payload = Payload,
       options = NonCommandOptions}) ->
    {TreeOptions, PutOptions} = split_put_options(NonCommandOptions),
    CommandArgs = #put_v1{path = PathPattern,
                          payload = Payload,
                          put_options = PutOptions,
                          tree_options = TreeOptions},
    NewCommand = #put_v{args = CommandArgs},
    convert_to_uniform_command1(NewCommand);
convert_to_uniform_command(
  #delete{path = PathPattern,
          options = TreeOptions}) ->
    CommandArgs = #delete_v1{path = PathPattern,
                             tree_options = TreeOptions},
    NewCommand = #delete_v{args = CommandArgs},
    convert_to_uniform_command1(NewCommand);
convert_to_uniform_command(
  #tx{'fun' = StandaloneFun, args = Args}) ->
    CommandArgs = #tx_v1{'fun' = StandaloneFun,
                         args = Args},
    NewCommand = #tx_v{args = CommandArgs},
    convert_to_uniform_command1(NewCommand);
convert_to_uniform_command(
  #register_trigger{id = TriggerId,
                    sproc = StoredProcPath,
                    event_filter = EventFilter}) ->
    StoredProcPath1 = khepri_path:realpath(StoredProcPath),
    Action = {sproc, StoredProcPath1},
    CommandArgs = #register_trigger_v1{id = TriggerId,
                                       event_filter = EventFilter,
                                       action = Action},
    NewCommand = #register_trigger_v{args = CommandArgs},
    convert_to_uniform_command1(NewCommand);
convert_to_uniform_command(
  #ack_triggered{triggered = ProcessedTriggers}) ->
    CommandArgs = #ack_triggered_v1{triggered = ProcessedTriggers},
    NewCommand = #ack_triggered_v{args = CommandArgs},
    convert_to_uniform_command1(NewCommand);
convert_to_uniform_command(
  #register_projection{pattern = PathPattern, projection = Projection}) ->
    CommandArgs = #register_projection_v1{pattern = PathPattern,
                                          projection = Projection},
    NewCommand = #register_projection_v{args = CommandArgs},
    convert_to_uniform_command1(NewCommand);
convert_to_uniform_command(
  #unregister_projections{names = Names}) ->
    CommandArgs = #unregister_projections_v1{names = Names},
    NewCommand = #unregister_projections_v{args = CommandArgs},
    convert_to_uniform_command1(NewCommand);
convert_to_uniform_command(
  #unregister_projection{name = Name}) ->
    %% This command was replaced by `#unregister_projections{}'. Therefore,
    %% convert it and recurse.
    %%
    %% For backward-compatibility; see {@link old_command()}.
    CommandArgs = #unregister_projections_v1{names = [Name]},
    NewCommand = #unregister_projections_v{args = CommandArgs},
    convert_to_uniform_command1(NewCommand);
convert_to_uniform_command(
  #dedup{} = Command) ->
    %% This command does not have a uniform/versioned equivalent as it is
    %% replaced with the `dedup_*' common arguments.
    Command;
convert_to_uniform_command(
  #dedup_ack{ref = CommandRef}) ->
    CommandArgs = #dedup_ack_v1{ref = CommandRef},
    NewCommand = #dedup_ack_v{args = CommandArgs},
    convert_to_uniform_command1(NewCommand);
convert_to_uniform_command(
  #drop_dedups{refs = RefsToDrop}) ->
    CommandArgs = #drop_dedups_v1{refs = RefsToDrop},
    NewCommand = #drop_dedups_v{args = CommandArgs},
    convert_to_uniform_command1(NewCommand);
convert_to_uniform_command(Command)
  when is_record(Command, put_v) orelse
       is_record(Command, delete_v) orelse
       is_record(Command, tx_v) orelse
       is_record(Command, register_trigger_v) orelse
       is_record(Command, ack_triggered_v) orelse
       is_record(Command, register_projection_v) orelse
       is_record(Command, unregister_projections_v) orelse
       is_record(Command, dedup_ack_v) orelse
       is_record(Command, drop_dedups_v) orelse
       is_record(Command, request_snapshot) orelse
       is_record(Command, cache_members_list) ->
    %% These are all uniform/versioned commands already. We list them
    %% explicitly to reduce the risk of programming errors with wildcard
    %% pattern matching.
    Command.

convert_to_uniform_command1(NewCommand) ->
    NewCommand1 = compute_command_size(NewCommand),
    NewCommand1.

-spec normalize_event_filter(EventFilter) -> NewEventFilter when
      EventFilter :: khepri_evf:event_filter(),
      NewEventFilter :: khepri_evf:event_filter().
%% @private

normalize_event_filter(#evf_tree{path = Path} = EventFilter) ->
    Path1 = khepri_path:realpath(Path),
    EventFilter1 = EventFilter#evf_tree{path = Path1},
    EventFilter1;
normalize_event_filter(#evf_process{} = EventFilter) ->
    EventFilter.

-spec post_apply(ApplyRet, Meta, Command) -> {State, Result, SideEffects} when
      ApplyRet :: {State, Result} | {State, Result, SideEffects},
      State :: state(),
      Result :: any(),
      Meta :: ra_machine:command_meta_data(),
      Command :: command() | old_command() | ra_machine:builtin_command(),
      SideEffects :: ra_machine:effects().
%% @private

post_apply({State, Result}, Meta, Command) ->
    post_apply({State, Result, []}, Meta, Command);
post_apply({State, Result, SideEffects}, Meta, Command) ->
    {State1, SideEffects1} = bump_unreleased_command_footprint(
                               State, SideEffects, Command, Meta),
    {State2, SideEffects2} = bump_applied_command_count(
                               State1, SideEffects1, Meta),
    {State3, SideEffects3} = drop_expired_dedups(
                               State2, SideEffects2, Meta),
    {State4, SideEffects4} = maybe_request_snapshot_from_machine(
                               State3, SideEffects3, Meta),
    {State4, Result, lists:reverse(SideEffects4)}.

-spec bump_applied_command_count(State, SideEffects, Meta) ->
    {NewState, NewSideEffects} when
      State :: state(),
      SideEffects :: ra_machine:effects(),
      Meta :: ra_machine:command_meta_data(),
      NewState :: state(),
      NewSideEffects :: ra_machine:effects().
%% @private

bump_applied_command_count(State, SideEffects, #{machine_version := MacVer}) ->
    case does_api_comply_with(snapshot_from_aux_handler, MacVer) of
        true ->
            {State, SideEffects};
        false ->
            Metrics = get_metrics(State),
            AppliedCmdCount0 = maps:get(applied_command_count, Metrics, 0),
            AppliedCmdCount = AppliedCmdCount0 + 1,
            Metrics1 = Metrics#{applied_command_count => AppliedCmdCount},
            State1 = set_metrics(State, Metrics1),
            {State1, SideEffects}
    end.

-spec bump_unreleased_command_footprint(State, SideEffects, Command, Meta) ->
    {NewState, NewSideEffects} when
      State :: khepri_machine:state(),
      SideEffects :: ra_machine:effects(),
      Command :: khepri_machine:command() |
                 khepri_machine:old_command() |
                 ra_machine:builtin_command(),
      Meta :: ra_machine:command_meta_data(),
      NewState :: khepri_machine:state(),
      NewSideEffects :: ra_machine:effects().
%% @doc Bump the unreleased command footprint from the command size, present in
%% the command common arguments.
%%
%% @private.

bump_unreleased_command_footprint(State, SideEffects, Command, Meta) ->
    case get_command_common_args(Command) of
        #common_v1{command_size = CommandSize}
          when is_integer(CommandSize) andalso CommandSize >= 0 ->
            bump_unreleased_command_footprint1(
              State, SideEffects, CommandSize, Meta);
        none ->
            {State, SideEffects};
        undefined ->
            {State, SideEffects}
    end.

bump_unreleased_command_footprint1(
  State, SideEffects, CommandSize, #{machine_version := MacVer}) ->
    case does_api_comply_with(snapshot_from_aux_handler, MacVer) of
        true ->
            SideEffect = {aux, {bump_unreleased_command_footprint, CommandSize}},
            SideEffects1 = [SideEffect | SideEffects],
            {State, SideEffects1};
        false ->
            Metrics = get_metrics(State),
            Footprint = maps:get(unreleased_command_footprint, Metrics, 0),
            Footprint1 = Footprint + CommandSize,
            Metrics1 = Metrics#{unreleased_command_footprint => Footprint1},
            State1 = set_metrics(State, Metrics1),
            {State1, SideEffects}
    end.

reset_metrics(State) ->
    Metrics = get_metrics(State),
    Metrics1 = maps:remove(applied_command_count, Metrics),
    Metrics2 = maps:remove(unreleased_command_footprint, Metrics1),
    Metrics3 = maps:remove(last_snapshot_request_timestamp, Metrics2),
    set_metrics(State, Metrics3).

-spec drop_expired_dedups(State, SideEffects, Meta) ->
    {NewState, NewSideEffects} when
      State :: state(),
      SideEffects :: ra_machine:effects(),
      Meta :: ra_machine:command_meta_data(),
      NewState :: state(),
      NewSideEffects :: ra_machine:effects().
%% @doc Removes any dedups from the `dedups' field in state that have expired
%% according to the timestamp in the handled command.
%%
%% This function is a no-op in any other version than version 1. This proved to
%% be expensive to execute as part of `apply/3' so dedup expiration moved to
%% the `handle_aux/5' for `tick' which is executed periodically. See that
%% function clause above for more information.
%%
%% @private

drop_expired_dedups(
  State, SideEffects,
  #{system_time := Timestamp,
    machine_version := MacVer}) when MacVer =< 1 ->
    Dedups = get_dedups(State),
    %% Historical note: `maps:filter/2' can be surprisingly expensive when
    %% used in a tight loop like `apply/3' depending on how many elements are
    %% retained. As of Erlang/OTP 27, the BIF which implements `maps:filter/2'
    %% collects any key-value pairs for which the predicate returns `true' into
    %% a list, sorts/dedups the list and then creates a new map. This is slow
    %% if the filter function always returns `true'. In cases like this where
    %% the common usage is to retain most elements, `maps:fold/3' plus a `case'
    %% expression and `maps:remove/2' is likely to be less expensive.
    Dedups1 = maps:filter(
                fun(_CommandRef, {_Reply, Expiry}) ->
                        Expiry >= Timestamp
                end, Dedups),
    State1 = set_dedups(State, Dedups1),
    {State1, SideEffects};
drop_expired_dedups(State, SideEffects, _Meta) ->
    %% No-op on versions 2 and higher.
    {State, SideEffects}.

%% In `does_command_support_common_args/1', `get_command_common_args/1' and
%% `set_command_common_args/2', we list supported commands exhaustively on
%% purpose: this will help us when a new command is introduced to not forget to
%% update this function.

-spec does_command_support_common_args(Command) -> SupportsCommonArgs when
      Command :: khepri_machine:command() |
                 khepri_machine:old_command() |
                 ra_machine:builtin_command(),
      SupportsCommonArgs :: boolean().

does_command_support_common_args(#put_v{}) ->
    true;
does_command_support_common_args(#delete_v{}) ->
    true;
does_command_support_common_args(#tx_v{}) ->
    true;
does_command_support_common_args(#register_trigger_v{}) ->
    true;
does_command_support_common_args(#ack_triggered_v{}) ->
    true;
does_command_support_common_args(#register_projection_v{}) ->
    true;
does_command_support_common_args(#unregister_projections_v{}) ->
    true;
does_command_support_common_args(#dedup_ack_v{}) ->
    true;
does_command_support_common_args(#drop_dedups_v{}) ->
    true;
does_command_support_common_args(#request_snapshot{}) ->
    true;
does_command_support_common_args(#cache_members_list{}) ->
    true;
does_command_support_common_args(#put{}) ->
    false;
does_command_support_common_args(#delete{}) ->
    false;
does_command_support_common_args(#tx{}) ->
    false;
does_command_support_common_args(#register_trigger{}) ->
    false;
does_command_support_common_args(#ack_triggered{}) ->
    false;
does_command_support_common_args(#register_projection{}) ->
    false;
does_command_support_common_args(#unregister_projection{}) ->
    false;
does_command_support_common_args(#unregister_projections{}) ->
    false;
does_command_support_common_args(#dedup{}) ->
    false;
does_command_support_common_args(#dedup_ack{}) ->
    false;
does_command_support_common_args(#drop_dedups{}) ->
    false;
does_command_support_common_args({Down, _Pid, _Reason})
  when Down =:= down orelse Down =:= really_down ->
    false;
does_command_support_common_args({nodeup, _Node}) ->
    false;
does_command_support_common_args({machine_version, _OldMacVer, _NewMacVer}) ->
    false;
does_command_support_common_args(_UnknownCommand) ->
    false.

-spec get_command_common_args(Command) -> Ret when
      Command :: khepri_machine:command() |
                 khepri_machine:old_command() |
                 ra_machine:builtin_command(),
      Ret :: CommonArgs | none | undefined,
      CommonArgs :: #common_v1{}.

get_command_common_args(#put_v{common = CommonArgs}) ->
    CommonArgs;
get_command_common_args(#delete_v{common = CommonArgs}) ->
    CommonArgs;
get_command_common_args(#tx_v{common = CommonArgs}) ->
    CommonArgs;
get_command_common_args(#register_trigger_v{common = CommonArgs}) ->
    CommonArgs;
get_command_common_args(#ack_triggered_v{common = CommonArgs}) ->
    CommonArgs;
get_command_common_args(#register_projection_v{common = CommonArgs}) ->
    CommonArgs;
get_command_common_args(#unregister_projections_v{common = CommonArgs}) ->
    CommonArgs;
get_command_common_args(#dedup_ack_v{common = CommonArgs}) ->
    CommonArgs;
get_command_common_args(#drop_dedups_v{common = CommonArgs}) ->
    CommonArgs;
get_command_common_args(#request_snapshot{common = CommonArgs}) ->
    CommonArgs;
get_command_common_args(#cache_members_list{common = CommonArgs}) ->
    CommonArgs;
get_command_common_args(#put{}) ->
    none;
get_command_common_args(#delete{}) ->
    none;
get_command_common_args(#tx{}) ->
    none;
get_command_common_args(#register_trigger{}) ->
    none;
get_command_common_args(#ack_triggered{}) ->
    none;
get_command_common_args(#register_projection{}) ->
    none;
get_command_common_args(#unregister_projection{}) ->
    none;
get_command_common_args(#unregister_projections{}) ->
    none;
get_command_common_args(#dedup{}) ->
    none;
get_command_common_args(#dedup_ack{}) ->
    none;
get_command_common_args(#drop_dedups{}) ->
    none;
get_command_common_args({Down, _Pid, _Reason})
  when Down =:= down orelse Down =:= really_down ->
    none;
get_command_common_args({nodeup, _Node}) ->
    none;
get_command_common_args({machine_version, _OldMacVer, _NewMacVer}) ->
    none;
get_command_common_args(_UnknownCommand) ->
    undefined.

-spec set_command_common_args(Command, CommonArgs) -> NewCommand when
      Command :: khepri_machine:command(),
      CommonArgs :: #common_v1{},
      NewCommand :: khepri_machine:command().

set_command_common_args(#put_v{} = Command, CommonArgs) ->
    Command#put_v{common = CommonArgs};
set_command_common_args(#delete_v{} = Command, CommonArgs) ->
    Command#delete_v{common = CommonArgs};
set_command_common_args(#tx_v{} = Command, CommonArgs) ->
    Command#tx_v{common = CommonArgs};
set_command_common_args(#register_trigger_v{} = Command, CommonArgs) ->
    Command#register_trigger_v{common = CommonArgs};
set_command_common_args(#ack_triggered_v{} = Command, CommonArgs) ->
    Command#ack_triggered_v{common = CommonArgs};
set_command_common_args(#register_projection_v{} = Command, CommonArgs) ->
    Command#register_projection_v{common = CommonArgs};
set_command_common_args(#unregister_projections_v{} = Command, CommonArgs) ->
    Command#unregister_projections_v{common = CommonArgs};
set_command_common_args(#dedup_ack_v{} = Command, CommonArgs) ->
    Command#dedup_ack_v{common = CommonArgs};
set_command_common_args(#drop_dedups_v{} = Command, CommonArgs) ->
    Command#drop_dedups_v{common = CommonArgs};
set_command_common_args(#request_snapshot{} = Command, CommonArgs) ->
    Command#request_snapshot{common = CommonArgs};
set_command_common_args(#cache_members_list{} = Command, CommonArgs) ->
    Command#cache_members_list{common = CommonArgs}.

-spec set_dedup_args(Command, CommandRef, Expiry) -> NewCommand when
      Command :: khepri_machine:command(),
      CommandRef :: reference(),
      Expiry :: integer(),
      NewCommand :: khepri_machine:command().

set_dedup_args(Command, CommandRef, Expiry)
  when is_reference(CommandRef) andalso
       is_integer(Expiry) ->
    CommonArgs = get_command_common_args(Command),
    CommonArgs1 = case CommonArgs of
                      #common_v1{} ->
                          CommonArgs#common_v1{dedup_ref = CommandRef,
                                               dedup_expiry = Expiry};
                      none ->
                          #common_v1{dedup_ref = CommandRef,
                                     dedup_expiry = Expiry}
                  end,
    Command1 = set_command_common_args(Command, CommonArgs1),
    Command1.

compute_command_size(Command) ->
    case does_command_support_common_args(Command) of
        true ->
            CommonArgs = get_command_common_args(Command),
            CommonArgs1 = case CommonArgs of
                              #common_v1{} -> CommonArgs;
                              none         -> #common_v1{}
                          end,
            Command1 = set_command_common_args(Command, CommonArgs1),
            CommandSize = erlang:external_size(Command1),
            CommonArgs2 = CommonArgs1#common_v1{command_size = CommandSize},
            Command2 = set_command_common_args(Command1, CommonArgs2),
            Command2;
        false ->
            Command
    end.

%% @private

state_enter(leader, State) ->
    SideEffects1 = emitted_triggers_to_side_effects(State, leader),
    SideEffects2 = non_emitted_triggers_to_side_effects(State, SideEffects1),
    SideEffects3 = keep_while_conds_to_side_effects(State, SideEffects2),
    SideEffects3;
state_enter(recovered, _State) ->
    SideEffects = [{aux, restore_projections},
                   {aux, cache_effective_machine_version},
                   {aux, mark_store_as_ready}],
    SideEffects;
state_enter(_StateName, _State) ->
    [].

mark_store_as_ready(StoreId) ->
    khepri_cluster:remember_store(StoreId).

%% @private

snapshot_installed(
  #{machine_version := NewMacVer}, NewState,
  #{machine_version := OldMacVer}, OldState) ->
    %% A snapshot might be installed on a follower member who has fallen
    %% sufficiently far behind in replication of the log from the leader. When
    %% a member installs a snapshot it needs to update its projections: new
    %% projections may have been registered since the snapshot or old ones
    %% unregistered. Projections which did not change need to be triggered
    %% with the new changes to state, similar to the `restore_projections' aux
    %% effect. Also see `update_projections/2'.
    %%
    %% Note that the snapshot installation might bump the effective machine
    %% version so we need to convert the old state to the new machine version.
    OldState1 = convert_state(OldState, OldMacVer, NewMacVer),
    ok = update_projections(OldState1, NewState),
    ok = clear_compiled_projection_tree(),

    SideEffects1 = [{aux, cache_effective_machine_version}],

    %% Triggers might have been emitted to run on this Ra member between the
    %% old state and the new one. Let's filter all new emitted triggers and
    %% reschedule execution if any. The fact that they should run on this Ra
    %% member is verified in the aux handler.
    EmittedTriggers1 = get_emitted_triggers(OldState),
    EmittedTriggers2 = get_emitted_triggers(NewState),
    NewlyEmittedTriggers = EmittedTriggers2 -- EmittedTriggers1,
    SideEffects2 = emitted_triggers_to_side_effects(
                     NewState, follower, NewlyEmittedTriggers, SideEffects1),

    SideEffects2.

%% @private

emitted_triggers_to_side_effects(State, RaState) ->
    StoreId = get_store_id(State),
    EmittedTriggers = get_emitted_triggers(State),
    emitted_triggers_to_side_effects(StoreId, RaState, EmittedTriggers, []).

emitted_triggers_to_side_effects(
  StoreId, RaState, TriggeredActions, SideEffects) ->
    {ModCalls, AuxEvents} = split_actions_executed_on_leader(
                              TriggeredActions),
    SideEffects1 = case ModCalls of
                       [] ->
                           SideEffects;
                       _ when RaState =/= leader ->
                           SideEffects;
                       _ ->
                           %% We emit a `mod_call' effect to wake up the event
                           %% handler process so it doesn't have to poll the
                           %% internal list.
                           SideEffect1 = {mod_call,
                                          khepri_event_handler,
                                          handle_triggered_actions,
                                          [StoreId, ModCalls]},
                           [SideEffect1 | SideEffects]
                   end,
    SideEffects2 = case AuxEvents of
                       [] ->
                           SideEffects1;
                       _ ->
                           SideEffect2 = {aux,
                                          {handle_triggered_actions,
                                           AuxEvents}},
                           [SideEffect2 | SideEffects1]
                   end,
    SideEffects2.

non_emitted_triggers_to_side_effects(State, SideEffects) ->
    Triggers = get_triggers(State),
    SideEffects1 = maps:fold(
                     fun(_TriggerId, #{event_filter := EventFilter}, SE) ->
                             event_filter_to_side_effect(EventFilter, SE)
                     end, SideEffects, Triggers),
    SideEffects1.

-spec overview(State) -> Overview when
      State :: khepri_machine:state(),
      Overview :: #{store_id := StoreId,
                    tree := NodeTree,
                    triggers := Triggers,
                    keep_while_conds := KeepWhileConds,
                    metrics := Metrics},
      StoreId :: khepri:store_id(),
      NodeTree :: khepri_utils:display_tree(),
      Triggers :: khepri_machine:triggers_map() |
                  khepri_machine:triggers_map_v2(),
      KeepWhileConds :: khepri_tree:keep_while_conds_map(),
      Metrics :: khepri_machine:metrics().
%% @private

overview(State) ->
    StoreId = get_store_id(State),
    Tree = get_tree(State),
    KeepWhileConds = get_keep_while_conds(State),
    Triggers = get_triggers(State),
    Metrics = get_metrics(State),
    TreeOptions = #{props_to_return => ?INTERNAL_LOOKUP_PROPS_TO_RETURN,
                    include_root_props => true},
    {ok, NodePropsMap} = khepri_tree:find_matching_nodes(
                           Tree, [?KHEPRI_WILDCARD_STAR_STAR], TreeOptions),
    MapFun = fun
                 (#{sproc := Sproc} = Props) ->
                     Props#{sproc => horus:to_fun(Sproc)};
                 (Props) ->
                     Props
             end,
    NodeTree = khepri_utils:flat_struct_to_tree(NodePropsMap, MapFun),
    #{store_id => StoreId,
      tree => NodeTree,
      triggers => Triggers,
      keep_while_conds => KeepWhileConds,
      metrics => Metrics}.

-spec version() -> MacVer when
      MacVer :: ?LATEST_MACVER.
%% @doc Returns the state machine version.

version() ->
    ?LATEST_MACVER.

-spec which_module(MacVer) -> Module when
      MacVer :: 0..?LATEST_MACVER,
      Module :: ?MODULE.
%% @doc Returns the state machine module corresponding to the given version.

which_module(MacVer)
  when MacVer >= 0 andalso MacVer =< ?LATEST_MACVER ->
    ?MODULE.

-define(
   PT_EFFECTIVE_MACVER(StoreId),
   {khepri, effective_machine_version, StoreId}).

-spec effective_version(StoreId) -> Ret when
      StoreId :: khepri:store_id(),
      Ret :: khepri:ok(EffectiveMacVer) | {error, Reason},
      EffectiveMacVer :: ra_machine:version(),
      Reason :: ?khepri_error(effective_machine_version_not_defined, map()).
%% @doc Returns the effective state machine version of the local Ra server.
%%
%% The effective machine version is queried from a cached value, not from the
%% actual Ra server, to be more efficient.

effective_version(StoreId) when ?IS_KHEPRI_STORE_ID(StoreId) ->
    Key = ?PT_EFFECTIVE_MACVER(StoreId),
    try
        EffectiveMacVer = persistent_term:get(Key),
        {ok, EffectiveMacVer}
    catch
        error:badarg ->
            ThisNode = node(),
            RaServer = khepri_cluster:node_to_member(StoreId, ThisNode),
            Reason = ?khepri_error(
                        effective_machine_version_not_defined,
                        #{store_id => StoreId,
                          ra_server => RaServer}),
            {error, Reason}
    end.

-spec cache_effective_machine_version(StoreId, EffectiveMacVer) -> ok when
      StoreId :: khepri:store_id(),
      EffectiveMacVer :: ra_machine:version().
%% @doc Caches effective machine version for fast query.
%%
%% The effective machine version is cached whenever the machine is initialised
%% and upgraded.
%%
%% @private

cache_effective_machine_version(StoreId, EffectiveMacVer) ->
    Key = ?PT_EFFECTIVE_MACVER(StoreId),
    persistent_term:put(Key, EffectiveMacVer).

-spec clear_cached_effective_machine_version(StoreId) -> ok when
      StoreId :: khepri:store_id().
%% @doc Clears the cached effective machine version.
%%
%% The cached effective machine version is cleared when the store is stopped.
%%
%% @private

clear_cached_effective_machine_version(StoreId) ->
    Key = ?PT_EFFECTIVE_MACVER(StoreId),
    _ = persistent_term:erase(Key),
    ok.

-spec api_behaviour_to_machine_version(Behaviour) -> Ret when
      Behaviour :: khepri_machine:api_behaviour(),
      Ret :: MacVer | undefined,
      MacVer :: 1..?LATEST_MACVER.
%% @doc Returns the state machine version that implemented the given API
%% behaviour.
%%
%% If the behaviour is unknown to this implementation, `undefined' is returned.

api_behaviour_to_machine_version(Behaviour) when is_atom(Behaviour) ->
    case ?API_BEHAV_MACVER_MAP of
        #{Behaviour := MacVer} -> MacVer;
        _                      -> undefined
    end.

-spec does_api_comply_with(Behaviour, MacVer | StoreId) -> DoesUse when
      Behaviour :: khepri_machine:api_behaviour(),
      MacVer :: ra_machine:version(),
      StoreId :: khepri:store_id(),
      DoesUse :: boolean().
%% @doc Indicates if a new behaviour of the transaction API is activated.
%%
%% The transaction code is compiled on one Erlang node with a specific version
%% of Khepri. However, it is executed on all members of the Khepri cluster.
%% Some Erlang nodes might use another version of Khepri, newer or older, and
%% the transaction API may differ.
%%
%% For instance in Khepri 0.17.x, the return values of the {@link
%% khepri_tx_adv} functions changed. The transaction code will have to handle
%% both versions of the API to work correctly. Thus it can use this function
%% to adapt.
%%
%% @returns true if the given behaviour is activated, false if it is not or if
%% the behaviour is unknown.

does_api_comply_with(Behaviour, MacVer) when is_integer(MacVer) ->
    RequiredVersion = api_behaviour_to_machine_version(Behaviour),
    is_integer(RequiredVersion) andalso MacVer >= RequiredVersion;
does_api_comply_with(Behaviour, StoreId)
  when ?IS_KHEPRI_STORE_ID(StoreId) ->
    case effective_version(StoreId) of
        {ok, MacVer} -> does_api_comply_with(Behaviour, MacVer);
        _            -> false
    end.

-spec wait_for_effective_machine_version(StoreId, MacVer, Timeout) -> Ret when
      StoreId :: khepri:store_id(),
      MacVer :: ra_machine:version() | latest,
      Timeout :: timeout(),
      Ret :: ok | {error, Reason},
      Reason :: timeout |
                ?khepri_error(effective_machine_version_not_defined, map()).
%% @doc Waits for the store to run the given machine version.
%%
%% @private

wait_for_effective_machine_version(StoreId, MacVer, Timeout)
  when MacVer =:= latest orelse
       (is_integer(MacVer) andalso MacVer >= 0) ->
    T0 = khepri_utils:start_timeout_window(Timeout),
    ExpectedMacVer = case MacVer of
                         latest -> version();
                         _      -> MacVer
                     end,
    case effective_version(StoreId) of
        {ok, EffectiveMacVer} ->
            case EffectiveMacVer >= ExpectedMacVer of
                true ->
                    ok;
                false when ?HAS_TIME_LEFT(Timeout) ->
                    timer:sleep(50),
                    NewTimeout = khepri_utils:end_timeout_window(Timeout, T0),
                    wait_for_effective_machine_version(
                      StoreId, ExpectedMacVer, NewTimeout);
                false ->
                    {error, timeout}
            end;
        {error, _} when ?HAS_TIME_LEFT(Timeout) ->
            timer:sleep(50),
            NewTimeout = khepri_utils:end_timeout_window(Timeout, T0),
            wait_for_effective_machine_version(
              StoreId, ExpectedMacVer, NewTimeout);
        {error, _} = Error ->
            Error
    end.

-spec wait_for_effective_behaviour(StoreId, Behaviour, Timeout) -> Ret when
      StoreId :: khepri:store_id(),
      Behaviour :: khepri_machine:api_behaviour(),
      Timeout :: timeout(),
      Ret :: ok | {error, Reason},
      Reason :: timeout |
                ?khepri_error(unknown_api_hehaviour, map()) |
                ?khepri_error(effective_machine_version_not_defined, map()).
%% @doc Waits for the store to support the given API behaviour.
%%
%% @private

wait_for_effective_behaviour(StoreId, Behaviour, Timeout) ->
    case api_behaviour_to_machine_version(Behaviour) of
        RequiredMacVer when is_integer(RequiredMacVer) ->
            wait_for_effective_machine_version(
              StoreId, RequiredMacVer, Timeout);
        undefined ->
            Reason = ?khepri_error(
                        unknown_api_hehaviour,
                        #{behaviour => Behaviour}),
            {error, Reason}
    end.

%% -------------------------------------------------------------------
%% Internal functions.
%% -------------------------------------------------------------------

execute_tx(State, StandaloneFun, Args, AllowUpdates, Meta)
  when ?IS_HORUS_FUN(StandaloneFun) ->
    Ret = khepri_tx_adv:run(State, StandaloneFun, Args, AllowUpdates, Meta),
    execute_tx1(Ret, Meta);
execute_tx(State, PathPattern, Args, AllowUpdates, Meta)
  when ?IS_KHEPRI_PATH_PATTERN(PathPattern) ->
    Ret = locate_sproc_and_execute_tx(
            State, PathPattern, Args, AllowUpdates, Meta),
    execute_tx1(Ret, Meta).

execute_tx1(Ret, #{machine_version := MacVer})
  when MacVer >= ?API_BEHAV_MACVER(transparent_tx_funs) ->
    Ret;
execute_tx1({State, Result, SideEffects}, _Meta) ->
    Result1 = case Result of
                  {txfun_ret, TxRet} -> TxRet;
                  _                  -> Result
              end,
    {State, Result1, SideEffects}.

locate_sproc_and_execute_tx(State, PathPattern, Args, AllowUpdates, Meta) ->
    Tree = get_tree(State),
    TreeOptions = #{expect_specific_node => true,
                    props_to_return => [raw_payload]},
    {StandaloneFun, Args1} =
    case khepri_tree:find_matching_nodes(Tree, PathPattern, TreeOptions) of
        {ok, Result} ->
            case maps:values(Result) of
                [#{raw_payload := #p_sproc{
                                     sproc = StoredProc,
                                     is_valid_as_tx_fun = ReadWrite}}]
                  when AllowUpdates andalso
                       (ReadWrite =:= ro orelse ReadWrite =:= rw) ->
                    {StoredProc, Args};
                [#{raw_payload := #p_sproc{
                                     sproc = StoredProc,
                                     is_valid_as_tx_fun = ro}}]
                  when not AllowUpdates ->
                    {StoredProc, Args};
                [#{raw_payload := #p_sproc{}}] ->
                    Reason = ?khepri_error(
                                sproc_invalid_as_tx_fun,
                                #{path => PathPattern}),
                    {fun failed_to_locate_sproc/1, [Reason]};
                _ ->
                    Reason = ?khepri_error(
                                no_sproc_at_given_path,
                                #{path => PathPattern}),
                    {fun failed_to_locate_sproc/1, [Reason]}
            end;
        {error, Reason} ->
            {fun failed_to_locate_sproc/1, [Reason]}
    end,
    khepri_tx_adv:run(State, StandaloneFun, Args1, AllowUpdates, Meta).

-spec failed_to_locate_sproc(Reason) -> no_return() when
      Reason :: any().
%% @private

failed_to_locate_sproc(Reason) ->
    erlang:error(Reason).

-spec insert_or_update_node(
    State, PathPattern, Payload, PutOptions, TreeOptions, SideEffects) ->
    Ret when
      State :: state(),
      PathPattern :: khepri_path:native_pattern(),
      Payload :: khepri_payload:payload(),
      PutOptions :: khepri:put_options(),
      TreeOptions :: khepri:tree_options(),
      SideEffects :: ra_machine:effects(),
      Ret :: {State, Result, ra_machine:effects()},
      Result :: khepri_machine:write_ret().
%% @private

insert_or_update_node(
  State, PathPattern, Payload, PutOptions, TreeOptions, SideEffects) ->
    Tree = get_tree(State),
    Ret1 = khepri_tree:insert_or_update_node(
             Tree, PathPattern, Payload, PutOptions, TreeOptions),
    case Ret1 of
        {ok, Tree1, AppliedChanges, Ret2} ->
            State1 = set_tree(State, Tree1),
            {State2, SideEffects1} = add_tree_change_side_effects(
                                       State, State1, AppliedChanges,
                                       SideEffects),
            {State2, {ok, Ret2}, SideEffects1};
        Error ->
            {State, Error, SideEffects}
    end.

-spec delete_matching_nodes(State, PathPattern, TreeOptions, SideEffects) ->
    Ret when
      State :: state(),
      PathPattern :: khepri_path:native_pattern(),
      TreeOptions :: khepri:tree_options(),
      SideEffects :: ra_machine:effects(),
      Ret :: {State, Result, ra_machine:effects()},
      Result :: khepri_machine:write_ret().
%% @private

delete_matching_nodes(State, PathPattern, TreeOptions, SideEffects) ->
    Tree = get_tree(State),
    Ret = khepri_tree:delete_matching_nodes(
            Tree, PathPattern, #{}, TreeOptions),
    case Ret of
        {ok, Tree1, AppliedChanges, Ret2} ->
            State1 = set_tree(State, Tree1),
            {State2, SideEffects1} = add_tree_change_side_effects(
                                       State, State1, AppliedChanges,
                                       SideEffects),
            {State2, {ok, Ret2}, SideEffects1};
        Error ->
            {State, Error, SideEffects}
    end.

add_tree_change_side_effects(
  InitialState, NewState, AppliedChanges, SideEffects) ->
    %% We make a map where for each affected tree node, we indicate the change
    %% (type + change arguments).
    Paths = lists:sort(maps:keys(AppliedChanges)),
    Events = lists:map(
               fun(Path) ->
                       #{Path := Change} = AppliedChanges,
                       #ev_tree{path = Path, change = Change}
               end, Paths),
    NewSideEffects = create_projection_side_effects(
                       InitialState, NewState, Events),
    {NewState1, NewSideEffects1} = add_trigger_side_effects(
                                     InitialState, NewState, Events,
                                     NewSideEffects),
    SideEffects1 = lists:reverse(NewSideEffects1, SideEffects),
    {NewState1, SideEffects1}.

create_projection_side_effects(InitialState, NewState, Events) ->
    InitialTree = get_tree(InitialState),
    NewTree = get_tree(NewState),
    ProjectionTree0 = get_projections(NewState),
    ProjectionTree = get_compiled_projection_tree(ProjectionTree0),
    lists:foldl(
      fun(#ev_tree{path = Path, change = Change}, Effects) ->
              create_projection_side_effects1(
                InitialTree, NewTree, ProjectionTree, Path, Change, Effects)
      end, [], Events).

create_projection_side_effects1(
  InitialTree, NewTree, ProjectionTree, Path, Change, Effects) ->
    create_projection_side_effects2(
      InitialTree, NewTree, ProjectionTree, Path, Change, Effects).

create_projection_side_effects2(
  InitialTree, NewTree, ProjectionTree, Path, Change, Effects) ->
    PatternMatchingTree = case Change of
                              {create, _} -> NewTree;
                              {update, _} -> NewTree;
                              {delete, _} -> InitialTree
                          end,
    khepri_pattern_tree:fold_matching(
      ProjectionTree,
      PatternMatchingTree,
      Path,
      fun(_PathPattern, Projections, Effects1) ->
              lists:foldl(
                fun(Projection, Effects2) ->
                        evaluate_projection(
                          InitialTree, NewTree, Path, Projection, Effects2)
                end, Effects1, Projections)
      end,
      Effects).

-spec evaluate_projection(InitialTree, NewTree, Path, Projection, Effects) ->
    Ret when
      InitialTree :: khepri_tree:tree(),
      NewTree :: khepri_tree:tree(),
      Path :: khepri_path:native_path(),
      Projection :: khepri_projection:projection(),
      Effects :: ra_machine:effects(),
      Ret :: ra_machine:effects().
%% @private

evaluate_projection(
  InitialTree, NewTree, Path, Projection, Effects) ->
    FindOptions = #{props_to_return => ?PROJECTION_PROPS_TO_RETURN,
                    expect_specific_node => true},
    InitialRet = khepri_tree:find_matching_nodes(
                   InitialTree, Path, FindOptions),
    InitialProps = case InitialRet of
                       {ok, #{Path := InitialProps0}} ->
                           InitialProps0;
                       _ ->
                           #{}
                   end,
    NewRet = khepri_tree:find_matching_nodes(
               NewTree, Path, FindOptions),
    NewProps = case NewRet of
                     {ok, #{Path := NewProps0}} ->
                         NewProps0;
                     _ ->
                         #{}
                 end,
    Trigger = #trigger_projection{path = Path,
                                  old_props = InitialProps,
                                  new_props = NewProps,
                                  projection = Projection},
    Effect = {aux, Trigger},
    [Effect | Effects].

-spec keep_while_conds_to_side_effects(State, SideEffects) ->
    NewSideEffects when
      State :: khepri_machine:state(),
      SideEffects :: ra_machine:effects(),
      NewSideEffects :: ra_machine:effects().
%% @private

keep_while_conds_to_side_effects(State, SideEffects) ->
    KeepWhileConds = get_keep_while_conds(State),
    SideEffects1 = maps:fold(
                     fun(_Watcher, KeepWhile, SE) ->
                             keep_while_to_side_effects(KeepWhile, SE)
                     end, SideEffects, KeepWhileConds),
    SideEffects1.

-spec keep_while_to_side_effects(KeepWhile, SideEffects) ->
    NewSideEffects when
      KeepWhile :: khepri_condition:native_keep_while(),
      SideEffects :: ra_machine:effects(),
      NewSideEffects :: ra_machine:effects().
%% @private

keep_while_to_side_effects(KeepWhile, SideEffects) when is_map(KeepWhile) ->
    SideEffects;
keep_while_to_side_effects(KeepWhile, SideEffects) when is_pid(KeepWhile) ->
    %% FIXME: When the `keep_while' condition on a PID is deleted (i.e. when
    %% the tree node using it is deleted), we should also demonitor the
    %% process.
    %%
    %% This is not really a problem because a `DOWN' message is interpreted
    %% using the existing `keep_while' conditions, so if the condition was
    %% deleted, it will be a no-op. However leaving a moritor around is a waste
    %% of resources. Demonitoring could happen lazily from a tick aux handler
    %% for instance.
    Pid = KeepWhile,
    SideEffect = {monitor, process, Pid},
    SideEffects1 = [SideEffect | SideEffects],
    SideEffects1.

-spec event_filter_to_side_effect(EventFilter, SideEffects) ->
    NewSideEffects when
      EventFilter :: khepri_evf:event_filter(),
      SideEffects :: ra_machine:effects(),
      NewSideEffects :: ra_machine:effects().
%% @private

event_filter_to_side_effect(#evf_tree{}, SideEffects) ->
    SideEffects;
event_filter_to_side_effect(#evf_process{pid = Pid}, SideEffects) ->
    SideEffect = {monitor, process, Pid},
    SideEffects1 = [SideEffect | SideEffects],
    SideEffects1.

add_trigger_side_effects(InitialState, NewState, Events, SideEffects) ->
    %% We want to consider the new state (with the updated tree), but we want
    %% to use triggers from the initial state, in case they were updated too.
    %% In other words, we want to evaluate triggers in the state they were at
    %% the time the change to the tree was requested.
    Triggers = get_triggers(InitialState),
    case Triggers =:= #{} of
        true ->
            {NewState, SideEffects};
        false ->
            StoreId = get_store_id(NewState),
            TriggeredActions = list_triggered_actions(
                                 InitialState, NewState, Events, Triggers),

            %% We record the list of triggered actions in the state machine's
            %% state. This is used to guaranty at-least-once execution of the
            %% trigger: the event handler process is supposed to ack when it
            %% executed the triggered action. If the Ra cluster changes leader
            %% in between, we know that we need to retry the execution.
            %%
            %% This could lead to multiple execution of the same trigger,
            %% therefore the action must be idempotent.
            EmittedTriggers = get_emitted_triggers(InitialState),
            %% FIXME: Add several copies of the emitted trigger (or use a
            %% refcount) if where = all_members. We need that for the ack
            %% mechanism.
            NewState1 = set_emitted_triggers(
                          NewState, EmittedTriggers ++ TriggeredActions),

            SideEffects1 = emitted_triggers_to_side_effects(
                             StoreId, leader, TriggeredActions, SideEffects),
            {NewState1, SideEffects1}
    end.

list_triggered_actions(InitialState, NewState, Events, Triggers) ->
    TriggeredActions =
    lists:foldl(
      fun(Event, TA) ->
              %% For each change, we evaluate each trigger.
              maps:fold(
                fun(TriggerId, TriggerProps, TA1) ->
                        evaluate_trigger(
                          InitialState, NewState, Event,
                          TriggerId, TriggerProps, TA1)
                end, TA, Triggers)
      end, [], Events),
    sort_triggered_actions(TriggeredActions).

evaluate_trigger(
  InitialState, NewState,
  #ev_tree{path = Path,
           change = {ChangeType, _ChangeAttrs}} = Event, TriggerId,
  #{event_filter := #evf_tree{path = PathPattern,
                              props = EventFilterProps}} = Trigger,
  TriggeredActions) ->
    %% For each trigger based on a tree event:
    %%   1. we verify the path of the changed tree node matches the monitored
    %%      path pattern in the event filter.
    %%   2. we verify the type of change matches the change filter in the
    %%      event filter.
    Tree = case ChangeType of
               delete -> get_tree(InitialState);
               _      -> get_tree(NewState)
           end,
    PathMatches = khepri_tree:does_path_match(Path, PathPattern, Tree),
    DefaultWatchedChanges = [create, update, delete],
    WatchedChanges = case EventFilterProps of
                         #{on_actions := []} ->
                             DefaultWatchedChanges;
                         #{on_actions := OnActions}
                           when is_list(OnActions) ->
                             OnActions;
                         _ ->
                             DefaultWatchedChanges
                     end,
    ChangeMatches = lists:member(ChangeType, WatchedChanges),
    case PathMatches andalso ChangeMatches of
        true ->
            evaluate_action(
              NewState, Event, TriggerId, Trigger, TriggeredActions);
        false ->
            TriggeredActions
    end;
evaluate_trigger(
  _InitialState, NewState,
  #ev_process{pid = Pid} = Event, TriggerId,
  #{event_filter := #evf_process{pid = Pid}} = Trigger,
  TriggeredActions) ->
    %% TODO: Match the exit reason if an optional pattern was provided.
    evaluate_action(
      NewState, Event, TriggerId, Trigger, TriggeredActions);
evaluate_trigger(
  _InitialState, _NewState, _Event, _TriggerId, _Trigger, TriggeredActions) ->
    %% The event does not match the event filter.
    TriggeredActions.

evaluate_action(State, Event, TriggerId, Trigger, TriggeredActions)
  when is_map_key(sproc, Trigger) orelse
       element(1, map_get(action, Trigger)) =:= sproc ->
    %% We locate the stored procedure. If the path doesn't point to an
    %% existing tree node, or if this tree node is not a stored procedure, the
    %% trigger is ignored.
    %%
    %% TODO: Should we return an error or at least log something? This could
    %% be considered noise if the trigger exists regardless of the presence of
    %% the stored procedure on purpose (for instance the caller code is being
    %% updated).
    Tree = get_tree(State),
    StoredProcPath = case Trigger of
                         #{sproc := SPP}           -> SPP;
                         #{action := {sproc, SPP}} -> SPP
                     end,
    case find_stored_proc(Tree, StoredProcPath) of
        undefined ->
            TriggeredActions;
        StoredProc ->
            EventFilter = maps:get(event_filter, Trigger),
            Triggered = case Trigger of
                            #{sproc := _} ->
                                %% With trigger v1, the only type of event is
                                %% a tree change.
                                #ev_tree{path = Path,
                                         change = {ChangeType, _ChangeAttrs}
                                        } = Event,
                                EventProps = #{path => Path,
                                               on_action => ChangeType},
                                #triggered{
                                   id = TriggerId,
                                   event_filter = EventFilter,
                                   sproc = StoredProc,
                                   props = EventProps};
                            #{action := {sproc, _},
                              where := Where} ->
                                #triggered_v2{
                                   id = TriggerId,
                                   event_filter = EventFilter,
                                   action = {sproc, StoredProc},
                                   where = Where,
                                   event = Event}
                        end,
            evaluate_where_option(State, Triggered, TriggeredActions)
    end;
evaluate_action(
  State, Event, TriggerId,
  #{event_filter := EventFilter,
    action := Action,
    where := Where},
  TriggeredActions) ->
    Triggered = #triggered_v2{
                   id = TriggerId,
                   event_filter = EventFilter,
                   action = Action,
                   where = Where,
                   event = Event},
    evaluate_where_option(State, Triggered, TriggeredActions).

evaluate_where_option(
  _State, #triggered{} = Triggered, TriggeredActions) ->
    [Triggered | TriggeredActions];
evaluate_where_option(
  _State, #triggered_v2{where = Where} = Triggered, TriggeredActions)
  when Where =/= all_members ->
    [Triggered | TriggeredActions];
evaluate_where_option(
  State, #triggered_v2{where = all_members} = Triggered, TriggeredActions) ->
    Members = get_cached_members(State),
    Triggered1 = lists:map(
                   fun(Member) ->
                           Triggered#triggered_v2{where = {member, Member}}
                   end, Members),
    Triggered1 ++ TriggeredActions.

find_stored_proc(Tree, StoredProcPath) ->
    TreeOptions = #{expect_specific_node => true,
                    props_to_return => ?INTERNAL_LOOKUP_PROPS_TO_RETURN},
    Ret = khepri_tree:find_matching_nodes(
            Tree, StoredProcPath, TreeOptions),
    %% Non-existing nodes and nodes which are not stored procedures are
    %% ignored.
    case Ret of
        {ok, #{StoredProcPath := #{sproc := StoredProc}}} -> StoredProc;
        _                                                 -> undefined
    end.

sort_triggered_actions(TriggeredActions) ->
    %% We first sort by priority, then by trigger ID if priorities are equal.
    %% The priority can be any integer (even negative integers). The default
    %% priority is 0.
    %%
    %% A higher priority (a greater integer) means that the triggered action
    %% will be executed before another one with lower priority (smaller
    %% integer).
    %%
    %% If the priorities are equal, a trigger with an ID earlier in
    %% alphabetical order will be executed before another one with an ID later
    %% in alphabetical order.
    lists:sort(
      fun(TriggerA, TriggerB) ->
              {IdA, EventFilterA} = get_trigger_id_and_event_filter(TriggerA),
              {IdB, EventFilterB} = get_trigger_id_and_event_filter(TriggerB),
              PrioA = khepri_evf:get_priority(EventFilterA),
              PrioB = khepri_evf:get_priority(EventFilterB),
              if
                  PrioA =:= PrioB -> IdA =< IdB;
                  true            -> PrioA > PrioB
              end
      end,
      TriggeredActions).

get_trigger_id_and_event_filter(
  #triggered{id = Id, event_filter = EventFilter}) ->
    {Id, EventFilter};
get_trigger_id_and_event_filter(
  #triggered_v2{id = Id, event_filter = EventFilter}) ->
    {Id, EventFilter}.

split_actions_executed_on_leader(TriggeredActions) ->
    lists:partition(
      fun
          (#triggered{}) ->
              %% Old triggers are always executed on the leader.
              true;
          (#triggered_v2{where = Where}) ->
              Where =:= leader
      end, TriggeredActions).

-spec get_compiled_projection_tree(ProjectionTree) -> CompiledProjectionTree
    when
      ProjectionTree :: khepri_machine:projection_tree(),
      CompiledProjectionTree :: khepri_machine:projection_tree().
%% @doc Gets the compiled version of the projection pattern tree.
%%
%% The pattern tree for projections must be compiled before it can be queried
%% into for changes to the store via {@link khepri_pattern_tree:fold/5}.
%%
%% This compiled pattern tree is cached in the process dictionary for the Ra
%% server process. If the cached value does not exist, `SourceProjectionTree'
%% is compiled with {@link khepri_pattern_tree:compile/1} and stored for
%% future lookups.
%%
%% @private

get_compiled_projection_tree(SourceProjectionTree) ->
    case get(compiled_projection_tree) of
        undefined ->
            CompiledProjectionTree = khepri_pattern_tree:compile(
                                       SourceProjectionTree),
            put(compiled_projection_tree, CompiledProjectionTree),
            CompiledProjectionTree;
        CompiledProjectionTree ->
            CompiledProjectionTree
    end.

-spec clear_compiled_projection_tree() -> ok.
%% @doc Erases the cached projection tree.
%%
%% This function should be called whenever the projection tree is changed:
%% whenever a projection is registered or unregistered.
%%
%% @see get_compiled_projection_tree/1.
%%
%% @private

clear_compiled_projection_tree() ->
    erase(compiled_projection_tree),
    ok.

%% -------------------------------------------------------------------
%% State record management functions.
%% -------------------------------------------------------------------

-spec is_state(State) -> IsState when
      State :: khepri_machine:state(),
      IsState :: boolean().
%% @doc Tells if the given argument is a valid state.
%%
%% @private

is_state(State) ->
    is_record(State, khepri_machine) orelse khepri_machine_v1:is_state(State).

-spec ensure_is_state(State) -> ok when
      State :: khepri_machine:state().
%% @doc Throws an exception if the given argument is not a valid state.
%%
%% @private

ensure_is_state(State) ->
    ?assert(is_state(State)),
    ok.

-spec get_config(State) -> Config when
      State :: khepri_machine:state(),
      Config :: khepri_config:machine_config().
%% @doc Returns the config from the given state.
%%
%% @private

get_config(#khepri_machine{config = Config}) ->
    Config;
get_config(State) ->
    khepri_machine_v1:get_config(State).

-spec set_config(State, Config) -> NewState when
      State :: khepri_machine:state_v4(),
      Config :: khepri_config:machine_config_v1(),
      NewState :: khepri_machine:state_v4().
%% @doc Replaces the config in the given state.
%%
%% There is no need to support `khepri_machine_v0' because the configuration is
%% never updated with machine versions before 4.
%%
%% @private

set_config(#khepri_machine{} = State, Config) ->
    State1 = State#khepri_machine{config = Config},
    State1.

-spec get_tree(State) -> Tree when
      State :: khepri_machine:state(),
      Tree :: khepri_tree:tree().
%% @doc Returns the tree from the given state.
%%
%% @private

get_tree(#khepri_machine{tree = Tree}) ->
    Tree;
get_tree(State) ->
    khepri_machine_v1:get_tree(State).

-spec set_tree(State, Tree) -> NewState when
      State :: khepri_machine:state(),
      Tree :: khepri_tree:tree(),
      NewState :: khepri_machine:state().
%% @doc Sets the tree in the given state.
%%
%% @private

set_tree(#khepri_machine{} = State, Tree) ->
    State#khepri_machine{tree = Tree};
set_tree(State, Tree) ->
    khepri_machine_v1:set_tree(State, Tree).

-spec get_root(State) -> Root when
      State :: khepri_machine:state(),
      Root :: khepri_tree:tree_node().
%% @doc Returns the root of the tree from the given state.
%%
%% @private

get_root(State) ->
    Tree = get_tree(State),
    Root = khepri_tree:get_root(Tree),
    Root.

-spec get_keep_while_conds(State) -> KeepWhileConds when
      State :: khepri_machine:state(),
      KeepWhileConds :: khepri_tree:keep_while_conds_map().
%% @doc Returns the `keep_while' conditions in the tree from the given state.
%%
%% @private

get_keep_while_conds(State) ->
    Tree = get_tree(State),
    KeepWhileConds = khepri_tree:get_keep_while_conds(Tree),
    KeepWhileConds.

-spec get_keep_while_conds_revidx(State) -> KeepWhileCondsRevIdx when
      State :: khepri_machine:state(),
      KeepWhileCondsRevIdx :: khepri_tree:keep_while_conds_revidx().
%% @doc Returns the `keep_while' conditions reverse index in the tree from the
%% given state.
%%
%% @private

get_keep_while_conds_revidx(State) ->
    Tree = get_tree(State),
    KeepWhileCondsRevIdx = khepri_tree:get_keep_while_conds_revidx(Tree),
    KeepWhileCondsRevIdx.

-spec get_triggers(State) -> Triggers when
      State :: khepri_machine:state(),
      Triggers :: khepri_machine:triggers_map() |
                  khepri_machine:triggers_map_v2().
%% @doc Returns the triggers from the given state.
%%
%% @private

get_triggers(#khepri_machine{triggers = Triggers}) ->
    Triggers;
get_triggers(State) ->
    khepri_machine_v1:get_triggers(State).

-spec set_triggers(State, Triggers) -> NewState when
      State :: khepri_machine:state(),
      Triggers :: khepri_machine:triggers_map() |
                  khepri_machine:triggers_map_v2(),
      NewState :: khepri_machine:state().
%% @doc Sets the triggers in the given state.
%%
%% @private

set_triggers(#khepri_machine{} = State, Triggers) ->
    State#khepri_machine{triggers = Triggers};
set_triggers(State, Triggers) ->
    khepri_machine_v1:set_triggers(State, Triggers).

-spec get_emitted_triggers(State) -> EmittedTriggers when
      State :: khepri_machine:state(),
      EmittedTriggers :: khepri_machine:triggered_list().
%% @doc Returns the emitted_triggers from the given state.
%%
%% @private

get_emitted_triggers(#khepri_machine{emitted_triggers = EmittedTriggers}) ->
    EmittedTriggers;
get_emitted_triggers(State) ->
    khepri_machine_v1:get_emitted_triggers(State).

-spec set_emitted_triggers(State, EmittedTriggers) -> NewState when
      State :: khepri_machine:state(),
      EmittedTriggers :: khepri_machine:triggered_list(),
      NewState :: khepri_machine:state().
%% @doc Sets the emitted_triggers in the given state.
%%
%% @private

set_emitted_triggers(#khepri_machine{} = State, EmittedTriggers) ->
    State#khepri_machine{emitted_triggers = EmittedTriggers};
set_emitted_triggers(State, EmittedTriggers) ->
    khepri_machine_v1:set_emitted_triggers(State, EmittedTriggers).

-spec get_projections(State) -> Projections when
      State :: khepri_machine:state(),
      Projections :: khepri_machine:projection_tree().
%% @doc Returns the projections from the given state.
%%
%% @private

get_projections(#khepri_machine{projections = Projections}) ->
    Projections;
get_projections(State) ->
    khepri_machine_v1:get_projections(State).

-spec has_projection(ProjectionTree, ProjectionName) -> boolean() when
      ProjectionTree :: khepri_machine:projection_tree(),
      ProjectionName :: khepri_projection:name().
%% @doc Determines if the given projection tree contains a projection.
%%
%% Two projections are considered equal if they have the same name.
%%
%% @private

has_projection(ProjectionTree, Name) when is_atom(Name) ->
    khepri_pattern_tree:any(
      ProjectionTree,
      fun(Projections) ->
              lists:any(
                fun(#khepri_projection{name = N}) ->
                        N =:= Name
                end, Projections)
      end).

-spec set_projections(State, Projections) -> NewState when
      State :: khepri_machine:state(),
      Projections :: khepri_machine:projection_tree(),
      NewState :: khepri_machine:state().
%% @doc Sets the projections in the given state.
%%
%% @private

set_projections(#khepri_machine{} = State, Projections) ->
    State#khepri_machine{projections = Projections};
set_projections(State, Projections) ->
    khepri_machine_v1:set_projections(State, Projections).

-spec get_metrics(State) -> Metrics when
      State :: khepri_machine:state(),
      Metrics :: khepri_machine:metrics().
%% @doc Returns the metrics from the given state.
%%
%% @private

get_metrics(#khepri_machine{metrics = Metrics}) ->
    Metrics;
get_metrics(State) ->
    khepri_machine_v1:get_metrics(State).

-spec set_metrics(State, Metrics) -> NewState when
      State :: khepri_machine:state(),
      Metrics :: khepri_machine:metrics(),
      NewState :: khepri_machine:state().
%% @doc Sets the metrics in the given state.
%%
%% @private

set_metrics(#khepri_machine{} = State, Metrics) ->
    State#khepri_machine{metrics = Metrics};
set_metrics(State, Metrics) ->
    khepri_machine_v1:set_metrics(State, Metrics).

-spec get_init_args(State) -> InitArgs when
      State :: khepri_machine:state(),
      InitArgs :: khepri_machine:machine_init_args().
%% @doc Returns the init arguments from the given state.
%%
%% If they are unavailable, an empty map is returned.
%%
%% @private

get_init_args(State) ->
    Metrics = get_metrics(State),
    InitArgs = maps:get(init_args, Metrics, #{}),
    InitArgs.

-spec set_init_args(State, InitArgs) -> NewState when
      State :: khepri_machine:state(),
      InitArgs :: khepri_machine:machine_init_args(),
      NewState :: khepri_machine:state().
%% @doc Records the init arguments in the given state.
%%
%% @private

set_init_args(State, InitArgs) ->
    Metrics = get_metrics(State),
    Metrics1 = Metrics#{init_args => InitArgs},
    set_metrics(State, Metrics1).

-spec get_dedups(State) -> Dedups when
      State :: khepri_machine:state(),
      Dedups :: khepri_machine:dedups_map().
%% @doc Returns the dedups from the given state.
%%
%% @private

get_dedups(#khepri_machine{dedups = Dedups}) ->
    Dedups;
get_dedups(State) ->
    khepri_machine_v1:get_dedups(State).

-spec set_dedups(State, Dedups) -> NewState when
      State :: khepri_machine:state(),
      Dedups :: khepri_machine:dedups_map(),
      NewState :: khepri_machine:state().
%% @doc Sets the dedups in the given state.
%%
%% @private

set_dedups(#khepri_machine{} = State, Dedups) ->
    State#khepri_machine{dedups = Dedups};
set_dedups(State, Dedups) ->
    khepri_machine_v1:set_dedups(State, Dedups).

-spec get_cached_members(State) -> Members when
      State :: khepri_machine:state(),
      Members :: khepri_machine:cached_members_list() | undefined.
%% @doc Returns the cached list of cluster members from the given state.
%%
%% @private

get_cached_members(#khepri_machine{cached_members = Members}) ->
    Members;
get_cached_members(_State) ->
    undefined.

-spec set_cached_members(State, Members) -> NewState when
      State :: khepri_machine:state(),
      Members :: khepri_machine:cached_members_list(),
      NewState :: khepri_machine:state().
%% @doc Sets the cached list of cluster members in the given state.
%%
%% @private

set_cached_members(#khepri_machine{} = State, Members) ->
    State#khepri_machine{cached_members = Members};
set_cached_members(State, _Members) ->
    State.

-spec get_store_id(State) -> StoreId when
      State :: khepri_machine:state(),
      StoreId :: khepri:store_id().
%% @doc Returns the store ID from the given state.
%%
%% @private

get_store_id(State) ->
    Config = get_config(State),
    StoreId = khepri_config:get_store_id(Config),
    StoreId.

-spec get_snapshot_interval(State) -> SnapshotInterval when
      State :: khepri_machine:state(),
      SnapshotInterval :: non_neg_integer().
%% @doc Returns the snapshot interval from the given state configuration.
%%
%% @private

get_snapshot_interval(State) ->
    Config = get_config(State),
    SnapshotInterval = khepri_config:get_snapshot_interval(Config),
    SnapshotInterval.

-spec get_unreleased_command_footprint_threshold(State) -> Threshold when
      State :: khepri_machine:state(),
      Threshold :: non_neg_integer().
%% @doc Returns the unreleased command footprint threshold from the given state
%% configuration.
%%
%% @private

get_unreleased_command_footprint_threshold(State) ->
    Config = get_config(State),
    Threshold = khepri_config:get_unreleased_command_footprint_threshold(
                  Config),
    Threshold.

-spec get_snapshot_time_interval(State) -> TimeInterval when
      State :: khepri_machine:state(),
      TimeInterval :: non_neg_integer().
%% @doc Returns the snapshot time interval in seconds from the given state
%% configuration.
%%
%% @private

get_snapshot_time_interval(State) ->
    Config = get_config(State),
    TimeInterval = khepri_config:get_snapshot_time_interval(Config),
    TimeInterval.

-spec assert_equal(State1, State2) -> ok when
      State1 :: khepri_machine:state(),
      State2 :: khepri_machine:state().

assert_equal(#khepri_machine{} = State1, #khepri_machine{} = State2) ->
    ?assertEqual(State1, State2),
    ok;
assert_equal(State1, State2) ->
    khepri_machine_v1:assert_equal(State1, State2).

-ifdef(TEST).
-spec make_virgin_state(InitArgs) -> State when
      InitArgs :: khepri_machine:machine_init_args(),
      State :: khepri_machine_v0:state().

make_virgin_state(InitArgs) ->
    khepri_machine_v0:init(InitArgs).
-endif.

-spec convert_state(OldState, OldMacVer, NewMacVer) -> NewState when
      OldState :: khepri_machine:state(),
      OldMacVer :: 0..?LATEST_MACVER,
      NewMacVer :: 1..?LATEST_MACVER,
      NewState :: khepri_machine:state().
%% @doc Converts a state to a newer version.
%%
%% @private

convert_state(State, OldMacVer, NewMacVer) ->
    lists:foldl(
      fun(N, State1) ->
              OldMacVer1 = N,
              NewMacVer1 = erlang:min(N + 1, NewMacVer),
              convert_state1(State1, OldMacVer1, NewMacVer1)
      end, State, lists:seq(OldMacVer, NewMacVer)).

-spec convert_state1(OldState, OldMacVer, NewMacVer) -> NewState when
      OldState :: khepri_machine:state(),
      OldMacVer :: 0..?LATEST_MACVER,
      NewMacVer :: 1..?LATEST_MACVER,
      NewState :: khepri_machine:state().
%% @doc Converts a state from one version to the next.
%%
%% @private

convert_state1(State, MacVer, MacVer) ->
    State;
convert_state1(State, 0, 1) ->
    %% To go from version 0 to version 1, we add the `dedups' fields at the
    %% end of the record. The default value is an empty map.
    ?assert(khepri_machine_v0:is_state(State)),
    Fields0 = khepri_machine_v0:state_to_list(State),
    Fields1 = Fields0 ++ [#{}],
    State1 = list_to_tuple(Fields1),
    ?assert(is_state(State1)),
    State1;
convert_state1(State, 1, 2) ->
    Tree = get_tree(State),
    Tree1 = khepri_tree:convert_tree(Tree, 1, 2),
    set_tree(State, Tree1);
convert_state1(State, 2, 3) ->
    State;
convert_state1(State, 3, 4) ->
    %% To go from version 3 to version 4, we add the `cached_members' fields
    %% at the end of the record. The default value is `undefined'.
    ?assert(khepri_machine_v1:is_state(State)),
    Fields0 = khepri_machine_v1:state_to_list(State),
    Fields1 = Fields0 ++ [undefined],
    State1 = list_to_tuple(Fields1),
    ?assert(is_state(State1)),

    Params = get_init_args(State1),
    Config0 = get_config(State1),
    Config1 = khepri_config:convert_config(Config0, 0, 1, Params),
    State2 = set_config(State1, Config1),

    Triggers = get_triggers(State2),
    Triggers1 = maps:map(
                  fun(_TriggerId, Trigger) ->
                          trigger_v1_to_v2(Trigger)
                  end, Triggers),
    State3 = set_triggers(State2, Triggers1),
    State3;
convert_state1(State, 4, 5) ->
    State1 = reset_metrics(State),
    State1.

trigger_v1_to_v2(#{sproc := StoredProcPath} = Trigger) ->
    Trigger1 = Trigger#{action => {sproc, StoredProcPath},
                        where => leader},
    Trigger2 = maps:remove(sproc, Trigger1),
    Trigger2;
trigger_v1_to_v2(#{action := {sproc, _}, where := _} = Trigger) ->
    %% Already in the `extended_trigger' format. A machine that does not
    %% comply with `extended_trigger' now stores a trigger in the old format
    %% (see `do_apply()' for `#register_trigger_v{}'), but releases 0.19.0
    %% to 0.19.3 stored the new format before `extended_trigger' as well. A
    %% store written by one of them holds such triggers when it is upgraded
    %% to the `extended_trigger' version, and refusing them here would crash
    %% the machine on every start.
    Trigger.

-spec update_projections(OldState, NewState) -> ok when
      OldState :: khepri_machine:state(),
      NewState :: khepri_machine:state().
%% @doc Updates the machine's projections to account for changes between two
%% states.
%%
%% This is used when installing a projection - the state will jump from the
%% given `OldState' before the snapshot was installed to the given `NewState'
%% after. When we swap states we need to update the projections: the records
%% in the projection tables themselves but also which projection tables exist.
%% The changes glossed over by the snapshot may include projection
%% registrations and unregistrations so we need to initialize new projections
%% and delete unregistered ones, and we need to ensure that the projection
%% tables are up to date for any projections which didn't change.
%%
%% @private

update_projections(OldState, NewState) ->
    OldTree = get_tree(OldState),
    OldProjections = set_of_projections(get_projections(OldState)),
    NewTree = get_tree(NewState),
    NewProjections = set_of_projections(get_projections(NewState)),

    CommonProjections = sets:intersection(OldProjections, NewProjections),
    DeletedProjections = sets:subtract(OldProjections, CommonProjections),
    CreatedProjections = sets:subtract(NewProjections, CommonProjections),

    %% Tear down any projections which were unregistered.
    sets:fold(
      fun({_Pattern, Projection}, _Acc) ->
              _ = khepri_projection:delete(Projection),
              ok
      end, ok, DeletedProjections),

    %% Initialize any new projections which were registered.
    sets:fold(
      fun({Pattern, Projection}, _Acc) ->
              ok = restore_projection(Projection, NewTree, Pattern)
      end, ok, CreatedProjections),

    %% Update in-place any projections which were not changed themselves (i.e.
    %% the projection name, function and pattern) between old and new states.
    %% To do this we will find the matching nodes in the old and new tree for
    %% the projection's pattern and trigger the projection based on each
    %% matching path's old and new properties.
    sets:fold(
      fun({Pattern, Projection}, _Acc) ->
              ok = update_projection(Pattern, Projection, OldTree, NewTree)
      end, ok, CommonProjections),

    ok.

-spec set_of_projections(ProjectionTree) -> Projections when
      ProjectionTree :: khepri_machine:projection_tree(),
      Element :: {khepri_path:native_pattern(),
                     khepri_projection:projection()},
      Projections :: sets:set(Element).
%% Folds the set of projections in a projection tree into a version 2 {@link
%% sets:set()}.
%%
%% @private

set_of_projections(ProjectionTree) ->
    khepri_pattern_tree:fold(
      ProjectionTree,
      fun(Pattern, Projections, Acc) ->
              lists:foldl(
                fun(Projection, Acc1) ->
                        Entry = {Pattern, Projection},
                        sets:add_element(Entry, Acc1)
                end, Acc, Projections)
      end, sets:new([{version, 2}])).

update_projection(Pattern, Projection, OldTree, NewTree) ->
    TreeOptions = #{props_to_return => ?PROJECTION_PROPS_TO_RETURN,
                    include_root_props => true},
    maybe
        %% Counts both sides, materializes the smaller side's matching node
        %% props, then folds over the larger side. This bounds peak memory to
        %% the smaller tree (plus some bookkeeping), instead of always
        %% materializing the old tree regardless of which side is actually
        %% larger.
        {ok, OldCount} ?= count_matching_nodes(OldTree, Pattern),
        {ok, NewCount} ?= count_matching_nodes(NewTree, Pattern),
        case OldCount =< NewCount of
            true ->
                update_projection1(
                  Pattern, Projection, old, OldTree, NewTree, TreeOptions);
            false ->
                update_projection1(
                  Pattern, Projection, new, NewTree, OldTree, TreeOptions)
        end
    else
        Error ->
            ?LOG_DEBUG(
               "Failed to refresh projection ~s due to an error finding "
               "matching nodes: ~p",
               [khepri_projection:name(Projection), Error],
               #{domain => [khepri, ra_machine]})
    end.

count_matching_nodes(Tree, Pattern) ->
    khepri_tree:fold(
      Tree, Pattern, fun khepri_tree:count_node_cb/3, 0,
      #{include_root_props => true}).

update_projection1(
  Pattern, Projection, MaterializedSide, MaterializedTree, FoldedTree,
  TreeOptions) ->
    %% Materializes the smaller side (`MaterializedTree') into a map, then
    %% folds over the larger side (`FoldedTree') to trigger the projection for
    %% each matching path as it is found.
    Ret = khepri_tree:find_matching_nodes(
            MaterializedTree, Pattern, TreeOptions),
    case Ret of
        {ok, MaterializedNodeProps} ->
            fold_and_trigger(
              Pattern, Projection, MaterializedSide, MaterializedNodeProps,
              FoldedTree, TreeOptions);
        Error ->
            ?LOG_DEBUG(
               "Failed to refresh projection ~s due to an error finding "
               "matching nodes in the ~s tree: ~p",
               [khepri_projection:name(Projection), MaterializedSide,
                Error],
               #{domain => [khepri, ra_machine]})
    end.

fold_and_trigger(
  Pattern, Projection, MaterializedSide, MaterializedNodeProps, FoldedTree,
  TreeOptions) ->
    %% Folds over `FoldedTree', looking up (and removing) each matching path
    %% from `MaterializedNodeProps' to trigger the projection immediately.
    Fun = fun(Path, FoldedProps, RemainingNodeProps) ->
                  case maps:take(Path, RemainingNodeProps) of
                      {MaterializedProps, RemainingNodeProps1} ->
                          trigger_projection(
                            Projection, MaterializedSide, Path,
                            MaterializedProps, FoldedProps),
                          RemainingNodeProps1;
                      error ->
                          trigger_projection(
                            Projection, MaterializedSide, Path,
                            #{}, FoldedProps),
                          RemainingNodeProps
                  end
          end,
    Ret = khepri_tree:fold(
            FoldedTree, Pattern, Fun, MaterializedNodeProps, TreeOptions),
    case Ret of
        {ok, RemainingNodeProps} ->
            trigger_remaining(
              Projection, MaterializedSide, RemainingNodeProps);
        Error ->
            FoldedSide = other_projection_side(MaterializedSide),
            ?LOG_DEBUG(
               "Failed to refresh projection ~s due to an error finding "
               "matching nodes in the ~s tree: ~p",
               [khepri_projection:name(Projection), FoldedSide, Error],
               #{domain => [khepri, ra_machine]})
    end.

trigger_remaining(Projection, MaterializedSide, NodeProps) ->
    %% The paths remaining in `NodeProps' after folding over the other side
    %% only matched on `MaterializedSide'.
    maps:foreach(
      fun(Path, MaterializedProps) ->
              trigger_projection(
                Projection, MaterializedSide, Path, MaterializedProps, #{})
      end, NodeProps).

other_projection_side(old) ->
    new;
other_projection_side(new) ->
    old.

trigger_projection(Projection, old, Path, OldProps, NewProps) ->
    khepri_projection:trigger(Projection, Path, OldProps, NewProps);
trigger_projection(Projection, new, Path, NewProps, OldProps) ->
    khepri_projection:trigger(Projection, Path, OldProps, NewProps).

%% -------------------------------------------------------------------
%% Snapshot management
%% (from state machine; unused with machine version >= 5).
%% -------------------------------------------------------------------

maybe_request_snapshot_from_machine(
  State, SideEffects, #{machine_version := MacVer, index := RaftIndex}) ->
    case does_api_comply_with(snapshot_from_aux_handler, MacVer) of
        true ->
            {State, SideEffects};
        false ->
            case should_request_snapshot_from_machine(State) of
                false ->
                    {State, SideEffects};
                {true, Reason} ->
                    release_cursor_from_machine(
                      State, RaftIndex, Reason, SideEffects)
            end
    end.

should_request_snapshot_from_machine(State) ->
    maybe
        continue ?= needs_snapshot_after_some_time(State),
        continue ?= request_snapshot_based_on_unreleased_command_footprint(
                      State),
        request_snapshot_based_on_applied_command_count(State)
    end.

needs_snapshot_after_some_time(State) ->
    StoreId = get_store_id(State),
    case does_api_comply_with(request_snapshot, StoreId) of
        true ->
            Metrics = get_metrics(State),
            Now = erlang:monotonic_time(second),
            TimeInterval = get_snapshot_time_interval(State),
            case Metrics of
                #{last_snapshot_request_timestamp := Last}
                  when Now - Last >= TimeInterval ->
                    %% The time since the last snapshot is long enough. We
                    %% still defer the decision to the functions that follow,
                    %% to not just take a snapshot every `TimeInterval' just
                    %% for the sake of it.
                    continue;
                #{last_snapshot_request_timestamp := _} ->
                    false;
                _ ->
                    continue
            end;
        false ->
            continue
    end.

request_snapshot_based_on_unreleased_command_footprint(State) ->
    StoreId = get_store_id(State),
    case does_api_comply_with(request_snapshot, StoreId) of
        true ->
            Metrics = get_metrics(State),
            Threshold = get_unreleased_command_footprint_threshold(State),
            case Metrics of
                #{unreleased_command_footprint := Footprint}
                  when Footprint >= Threshold ->
                    Reason = io_lib:format(
                               "unreleased command footprint (~b bytes) >= "
                               "threshold (~b bytes)",
                               [Footprint, Threshold]),
                    {true, Reason};
                #{unreleased_command_footprint := _} ->
                    false;
                _ ->
                    continue
            end;
        false ->
            continue
    end.

request_snapshot_based_on_applied_command_count(State) ->
    SnapshotInterval = get_snapshot_interval(State),
    Metrics = get_metrics(State),
    AppliedCmdCount = maps:get(applied_command_count, Metrics, 0),
    case AppliedCmdCount < SnapshotInterval of
        true ->
            false;
        false ->
            Reason = io_lib:format(
                       "~b commands applied >= "
                       "snapshot interval of ~b",
                       [AppliedCmdCount, SnapshotInterval]),
            {true, Reason}
    end.

release_cursor_from_machine(State, RaftIndex, Reason, SideEffects) ->
    ?LOG_DEBUG(
       "Move release cursor from state machine, reason: ~ts",
       [Reason],
       #{domain => [khepri, ra_machine]}),
    State1 = reset_metrics(State),
    ReleaseCursor = {release_cursor, RaftIndex, State1},
    SideEffects1 = [ReleaseCursor | SideEffects],
    State2 = record_snapshot_timestamp(State1),
    {State2, SideEffects1}.

record_snapshot_timestamp(State) ->
    Now = erlang:monotonic_time(second),
    Metrics = get_metrics(State),
    Metrics1 = Metrics#{last_snapshot_request_timestamp => Now},
    State1 = set_metrics(State, Metrics1),
    State1.

needs_snapshot_to_fix_timestamp(State) when is_tuple(State) ->
    Metrics = get_metrics(State),
    needs_snapshot_to_fix_timestamp(Metrics);
needs_snapshot_to_fix_timestamp(Metrics) when is_map(Metrics) ->
    %% When the snapshot decision was updated to use the unreleased command
    %% footprint, we used used a timestamp to avoid requesting snapshot too
    %% often. Unfortunatly, the timestamp is based on the monotonic clock which
    %% is basically the Erlang VM uptime. Therefore on VM restart, the clock
    %% would go back to zero, meaning that a previous timestamp would be in the
    %% future.
    %%
    %% Here, we detect if the timestamp is in the future and request a snapshot
    %% if that's the case to fix the timestamp.
    Now = erlang:monotonic_time(second),
    case Metrics of
        #{last_snapshot_request_timestamp := Last}
          when Last > Now ->
            %% The timestamp is in the future, we need a snapshot to
            %% record a new timestamp.
            true;
        _ ->
            false
    end.

request_snapshot_to_fix_timestamp(State, SideEffects) ->
    StoreId = get_store_id(State),
    %% We request the snapshot using the `khepri_machine' API from a dedicated
    %% ephemeral process because we want this to also work when triggered from
    %% a follower (`append' or `mod_call' side effects are only interpreted by
    %% a leader).
    _ = spawn(fun() -> do_request_snapshot_to_fix_timestamp(StoreId) end),
    SideEffects.

do_request_snapshot_to_fix_timestamp(StoreId) ->
    %% To avoid concurrent attempts of fixing the same timestamp, we use a
    %% lock.
    Lock = {{request_snapshot_to_fix_timestamp, StoreId}, self()},
    global:set_lock(Lock, [node()]),
    try
        do_request_snapshot_to_fix_timestamp_locked(StoreId)
    after
        global:del_lock(Lock, [node()])
    end.

do_request_snapshot_to_fix_timestamp_locked(StoreId) ->
    %% Again, to avoid several attempts in a row to fix the same timestamp
    %% because of the async nature of the command, we check again if the fix is
    %% still needed inside the lock.
    Metrics = khepri_machine:process_query(
                StoreId, fun khepri_machine:get_metrics/1, #{}),
    case is_map(Metrics) of
        true ->
            case needs_snapshot_to_fix_timestamp(Metrics) of
                true ->
                    ?LOG_DEBUG(
                       "Last snapshot timestamp of store `~s` is in the "
                       "future, requesting a new snapshot to fix it",
                       [StoreId],
                       #{domain => [khepri, ra_machine]}),
                    Reason = "snapshot timestamp in the future; fixing it",
                    _ = request_snapshot(StoreId, Reason, #{}),
                    ok;
                false ->
                    ok
            end;
        false ->
            ok
    end.

%% -------------------------------------------------------------------
%% Snapshot management
%% (from aux handler; used with machine version >= 5).
%% -------------------------------------------------------------------

maybe_request_snapshot_from_aux(AuxState, IntState, SideEffects) ->
    EffectiveMacVer = ra_aux:effective_machine_version(IntState),
    case does_api_comply_with(snapshot_from_aux_handler, EffectiveMacVer) of
        true ->
            Now = take_snaspshot_timestamp(),
            case should_request_snapshot_from_aux(AuxState, IntState, Now) of
                false ->
                    {AuxState, SideEffects};
                {true, Reason} ->
                    release_cursor_from_aux(
                      AuxState, IntState, SideEffects, Now, Reason)
            end;
        false ->
            {AuxState, SideEffects}
    end.

should_request_snapshot_from_aux(AuxState, IntState, Now) ->
    maybe
        continue ?= permits_snapshot_after_some_time(AuxState, IntState, Now),
        continue ?= wants_snapshot_based_on_unreleased_command_footprint(
                      AuxState, IntState),
        false
    end.

take_snaspshot_timestamp() ->
    erlang:system_time(second).

permits_snapshot_after_some_time(AuxState, IntState, Now) ->
    EffectiveMacVer = ra_aux:effective_machine_version(IntState),
    ?assert(does_api_comply_with(snapshot_from_aux_handler, EffectiveMacVer)),

    Last = khepri_machine_aux:get_last_snapshot_request_timestamp(AuxState),
    if
        is_integer(Last) ->
            ?assert(Now >= Last),

            State = ra_aux:machine_state(IntState),
            TimeInterval = get_snapshot_time_interval(State),
            case Now - Last < TimeInterval of
                true ->
                    false;
                false ->
                    %% The time since the last snapshot is long enough. We
                    %% still defer the decision to the functions that follows,
                    %% to not just take a snapshot every `TimeInterval' just
                    %% for the sake of it.
                    continue
            end;
        true ->
            ?assertEqual(undefined, Last),
            continue
    end.

wants_snapshot_based_on_unreleased_command_footprint(AuxState, IntState) ->
    EffectiveMacVer = ra_aux:effective_machine_version(IntState),
    ?assert(does_api_comply_with(snapshot_from_aux_handler, EffectiveMacVer)),

    State = ra_aux:machine_state(IntState),
    Threshold = get_unreleased_command_footprint_threshold(State),
    Footprint = khepri_machine_aux:get_unreleased_command_footprint(AuxState),
    ?assert(is_integer(Footprint)),
    case Footprint < Threshold of
        true ->
            continue;
        false ->
            Reason = io_lib:format(
                       "unreleased command footprint (~b bytes) >= "
                       "threshold (~b bytes)",
                       [Footprint, Threshold]),
            {true, Reason}
    end.

release_cursor_from_aux(AuxState, IntState, SideEffects, Now, Reason) ->
    ?LOG_DEBUG(
       "Move release cursor from aux handler, reason: ~ts",
       [Reason],
       #{domain => [khepri, ra_machine]}),
    AuxState1 = khepri_machine_aux:set_last_snapshot_request_timestamp(
                  AuxState, Now),
    AuxState2 = khepri_machine_aux:reset_unreleased_command_footprint(
                  AuxState1),

    RaftIndex = ra_aux:last_applied(IntState),
    State = ra_aux:machine_state(IntState),
    ReleaseCursor = {release_cursor, RaftIndex, State},
    SideEffects1 = [ReleaseCursor | SideEffects],

    {AuxState2, SideEffects1}.
