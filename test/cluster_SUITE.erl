%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright © 2022-2026 Broadcom. All Rights Reserved. The term "Broadcom"
%% refers to Broadcom Inc. and/or its subsidiaries.
%%

-module(cluster_SUITE).

-include_lib("kernel/include/logger.hrl").
-include_lib("eunit/include/eunit.hrl").
-include_lib("common_test/include/ct.hrl").

-include_lib("ra/src/ra.hrl").

-include("include/khepri.hrl").
-include("src/khepri_error.hrl").
-include("src/khepri_machine.hrl").

-export([all/0,
         groups/0,
         init_per_suite/1,
         end_per_suite/1,
         init_per_group/2,
         end_per_group/2,
         init_per_testcase/2,
         end_per_testcase/2,

         can_start_a_single_node/1,
         can_restart_a_single_node_with_ra_server_config/1,
         handle_timeout_during_recovery/1,
         can_query_members_with_a_single_node/1,
         can_wait_for_leader_with_a_single_node/1,
         fail_to_start_with_bad_ra_server_config/1,
         can_start_a_three_node_cluster/1,
         can_join_several_times_a_three_node_cluster/1,
         can_rejoin_after_a_reset_in_a_three_node_cluster/1,
         can_repair_an_implitcly_restarted_store/1,
         can_restart_nodes_in_a_three_node_cluster/1,
         can_reset_a_cluster_member/1,
         can_query_members_with_a_three_node_cluster/1,
         can_wait_for_leader_with_a_three_node_cluster/1,
         can_start_cluster_using_initial_members_1/1,
         can_start_cluster_using_initial_members_2/1,
         an_empty_initial_members_is_ignored/1,
         non_existent_initial_members_is_an_error/1,
         fail_to_join_if_not_started/1,
         fail_to_join_non_existing_node/1,
         fail_to_join_non_existing_store/1,
         can_use_default_store_on_single_node/1,
         can_start_store_in_specified_data_dir_on_single_node/1,
         handle_leader_down_on_three_node_cluster_command/1,
         handle_leader_down_on_three_node_cluster_response/1,
         requesting_snapshot_on_old_machine_does_not_crash/1,
         can_set_snapshot_interval/1,
         can_use_snapshot_strategy_from_macver4/1,
         can_use_snapshot_strategy_from_macver5/1,
         can_repair_invalid_snapshot_timestamp/1,
         can_repair_invalid_snapshot_timestamp_from_leader/1,
         can_repair_invalid_snapshot_timestamp_from_follower/1,
         projections_are_consistent_on_three_node_cluster/1,
         projections_are_updated_when_a_snapshot_is_installed/1,
         async_command_leader_change_in_three_node_cluster/1,
         spam_txs_during_election/1,
         spam_changes_during_unregister_projections/1,
         can_wait_for_effective_behaviour/1,
         trigger_based_on_process_event_works/1,
         process_event_is_delayed_during_node_down_1/1,
         process_event_is_delayed_during_node_down_2/1,
         process_event_is_delayed_during_node_down_3/1,
         trigger_runs_on_leader/1,
         trigger_runs_on_follower/1,
         trigger_runs_on_local_member/1,
         trigger_runs_on_all_members/1,
         trigger_runs_on_leader_if_non_member_target/1,
         trigger_options_rejected_before_v3/1,
         process_based_keep_while_rejected_before_v3/1,

         start_monitored_proc/0]).

all() ->
    [
     {group, all}
    ].

groups() ->
    [
     {all, [parallel],
      [
       {single_node, [],
        [
         {non_parallel, [],
          [
           can_use_default_store_on_single_node,
           can_start_store_in_specified_data_dir_on_single_node,
           requesting_snapshot_on_old_machine_does_not_crash,
           can_set_snapshot_interval,
           can_use_snapshot_strategy_from_macver4,
           can_use_snapshot_strategy_from_macver5,
           can_repair_invalid_snapshot_timestamp,
           trigger_options_rejected_before_v3,
           process_based_keep_while_rejected_before_v3
          ]},
         {parallel, [parallel],
          [
           can_start_a_single_node,
           can_restart_a_single_node_with_ra_server_config,
           handle_timeout_during_recovery,
           can_query_members_with_a_single_node,
           can_wait_for_leader_with_a_single_node,
           fail_to_start_with_bad_ra_server_config,
           an_empty_initial_members_is_ignored,
           non_existent_initial_members_is_an_error,
           fail_to_join_non_existing_node,
           can_wait_for_effective_behaviour,
           trigger_based_on_process_event_works
          ]}
        ]},
       {cluster, [],
        [
         {set1, [parallel],
          [
           can_start_a_three_node_cluster,
           can_join_several_times_a_three_node_cluster,
           can_rejoin_after_a_reset_in_a_three_node_cluster,
           can_repair_an_implitcly_restarted_store,
           can_restart_nodes_in_a_three_node_cluster,
           can_reset_a_cluster_member,
           can_query_members_with_a_three_node_cluster,
           can_wait_for_leader_with_a_three_node_cluster,
           can_start_cluster_using_initial_members_1,
           can_start_cluster_using_initial_members_2,
           fail_to_join_if_not_started,
           fail_to_join_non_existing_store,
           handle_leader_down_on_three_node_cluster_command
          ]},
         {set2, [parallel],
          [
           handle_leader_down_on_three_node_cluster_response,
           projections_are_consistent_on_three_node_cluster,
           projections_are_updated_when_a_snapshot_is_installed,
           async_command_leader_change_in_three_node_cluster,
           spam_txs_during_election,
           spam_changes_during_unregister_projections,
           can_wait_for_effective_behaviour,
           can_repair_invalid_snapshot_timestamp_from_leader,
           can_repair_invalid_snapshot_timestamp_from_follower
          ]},
         {set3, [parallel],
          [
           process_event_is_delayed_during_node_down_1,
           process_event_is_delayed_during_node_down_2,
           process_event_is_delayed_during_node_down_3,
           trigger_runs_on_leader,
           trigger_runs_on_follower,
           trigger_runs_on_local_member,
           trigger_runs_on_all_members,
           trigger_runs_on_leader_if_non_member_target
          ]}
        ]}
      ]}
    ].

init_per_suite(Config) ->
    helpers:basic_logger_config(),
    ok = cth_log_redirect:handle_remote_events(true),
    ok = helpers:start_epmd(),
    case net_kernel:start(?MODULE, #{name_domain => shortnames}) of
        {ok, _} ->
            [{started_net_kernel, true} | Config];
        _ ->
            ?assertNotEqual(nonode@nohost, node()),
            [{started_net_kernel, false} | Config]
    end.

end_per_suite(Config) ->
    _ = case ?config(started_net_kernel, Config) of
            true  -> net_kernel:stop();
            false -> ok
        end,
    ok.

init_per_group(single_node, Config) ->
    helpers:setup_node(),
    [{use_cluster, false} | Config];
init_per_group(cluster, Config) ->
    helpers:setup_node(),
    [{use_cluster, true} | Config];
init_per_group(_Group, Config) ->
    Config.

end_per_group(_Group, _Config) ->
    ok.

init_per_testcase(Testcase, Config)
  when Testcase =:= can_use_default_store_on_single_node orelse
       Testcase =:= can_start_store_in_specified_data_dir_on_single_node ->
    Config;
init_per_testcase(Testcase, Config) ->
    case ?config(use_cluster, Config) of
        false ->
            {ok, _} = application:ensure_all_started(khepri),
            Props = helpers:start_ra_system(Testcase),
            [{ra_system_props, #{node() => #{props => Props}}} | Config];
        true ->
            NodeCount = case Testcase of
                            spam_txs_during_election -> 2;
                            _                        -> 3
                        end,
            Nodes = helpers:start_n_nodes(?MODULE, Testcase, NodeCount),
            PropsPerNode0 = [begin
                                 {ok, _} = peer:call(
                                             Peer, application, ensure_all_started,
                                             [khepri], infinity),
                                 Props = peer:call(
                                           Peer, helpers, start_ra_system,
                                           [Testcase], infinity),
                                 {Node, #{peer => Peer, props => Props}}
                             end || {Node, Peer} <- Nodes],
            PropsPerNode = maps:from_list(PropsPerNode0),
            [{ra_system_props, PropsPerNode}, {peer_nodes, Nodes} | Config]
    end.

end_per_testcase(Testcase, _Config)
  when Testcase =:= can_use_default_store_on_single_node orelse
       Testcase =:= can_start_store_in_specified_data_dir_on_single_node ->
    ok;
end_per_testcase(_Testcase, Config) ->
    PropsPerNode = ?config(ra_system_props, Config),
    maps:foreach(
      fun
          (Node, #{peer := Peer, props := Props}) ->
              try
                  _ = peer:call(
                        Peer, helpers, stop_ra_system, [Props], infinity),
                  _ = helpers:stop_erlang_node(Node, Peer)
              catch
                  _:_ ->
                      ok
              end;
          (_Node, #{props := Props}) ->
              helpers:stop_ra_system(Props)
      end, PropsPerNode),
    ok.

can_start_a_single_node(Config) ->
    RaSystem = helpers:get_ra_system_name(Config),
    StoreId = RaSystem,

    ct:pal("Use database before starting it"),
    ?assertEqual(
       {error, noproc},
       khepri:put(StoreId, [foo], value1)),
    ?assertEqual(
       {error, noproc},
       khepri:get(StoreId, [foo])),

    ct:pal("Start database"),
    ?assertEqual(
       {ok, StoreId},
       khepri:start(RaSystem, StoreId)),

    ct:pal("Use database after starting it"),
    ?assertEqual(ok, khepri:put(StoreId, [foo], value2)),
    ?assertEqual({ok, value2}, khepri:get(StoreId, [foo])),

    ct:pal("Stop database"),
    ?assertEqual(
       ok,
       khepri:stop(StoreId)),

    %% TODO: Verify that the server process exited.

    ct:pal("Use database after stopping it"),
    ?assertEqual(
       {error, noproc},
       khepri:put(StoreId, [foo], value3)),
    ?assertEqual(
       {error, noproc},
       khepri:get(StoreId, [foo])),

    ok.

can_restart_a_single_node_with_ra_server_config(Config) ->
    RaSystem = helpers:get_ra_system_name(Config),
    StoreId = RaSystem,

    ct:pal("Start database"),
    RaServerConfig = #{cluster_name => StoreId},
    ?assertEqual(
       {ok, StoreId},
       khepri:start(RaSystem, RaServerConfig)),

    ct:pal("Use database after starting it"),
    ?assertEqual(ok, khepri:put(StoreId, [foo], value1)),
    ?assertEqual({ok, value1}, khepri:get(StoreId, [foo])),

    ct:pal("Stop database"),
    ?assertEqual(
       ok,
       khepri:stop(StoreId)),

    ct:pal("Restart database"),
    ?assertEqual(
       {ok, StoreId},
       khepri:start(RaSystem, RaServerConfig, infinity)),

    ct:pal("Use database after restarting it"),
    ?assertEqual(ok, khepri:put(StoreId, [foo], value2)),
    ?assertEqual({ok, value2}, khepri:get(StoreId, [foo])),

    ct:pal("Stop database"),
    ?assertEqual(
       ok,
       khepri:stop(StoreId)),

    %% TODO: Verify that the server process exited.

    ct:pal("Use database after stopping it"),
    ?assertEqual(
       {error, noproc},
       khepri:put(StoreId, [foo], value3)),
    ?assertEqual(
       {error, noproc},
       khepri:get(StoreId, [foo])),

    ok.

handle_timeout_during_recovery(Config) ->
    RaSystem = helpers:get_ra_system_name(Config),
    StoreId = RaSystem,

    ct:pal("Start database"),
    RaServerConfig = #{cluster_name => StoreId},
    ?assertEqual(
       {ok, StoreId},
       khepri:start(RaSystem, RaServerConfig)),

    TxCount = 40,
    ct:pal("Execute slow transactions:"),
    lists:foreach(
      fun(I) ->
              ct:pal("- transaction ~b/~b", [I, TxCount]),
              ?assertEqual(
                 ok,
                 khepri:transaction(
                   StoreId,
                   fun() -> timer:sleep(100) end, rw))
      end, lists:seq(1, TxCount)),

    ct:pal("Stop database"),
    ?assertEqual(
       ok,
       khepri:stop(StoreId)),

    ct:pal("Restart database"),
    ?assertEqual(
       {ok, StoreId},
       khepri:start(RaSystem, RaServerConfig, infinity)),

    ct:pal("Wait for leader for 6 seconds"),
    ?assertEqual(
       ok,
       khepri_cluster:wait_for_leader(StoreId, 6000)),

    ct:pal("Stop database"),
    ?assertEqual(
       ok,
       khepri:stop(StoreId)),

    ct:pal("Restart database"),
    ?assertEqual(
       {ok, StoreId},
       khepri:start(RaSystem, RaServerConfig, infinity)),

    ct:pal("Wait for leader for 3 seconds"),
    ?assertEqual(
       {error, timeout},
       khepri_cluster:wait_for_leader(StoreId, 3000)),

    ok.

can_query_members_with_a_single_node(Config) ->
    Node = node(),
    RaSystem = helpers:get_ra_system_name(Config),
    StoreId = RaSystem,

    ct:pal("Query members before starting database"),
    ?assertEqual(
       {error, noproc},
       khepri_cluster:members(StoreId)),
    ?assertEqual(
       {error, noproc},
       khepri_cluster:members(StoreId, #{timeout => 1000})),
    ?assertEqual(
       {error, noproc},
       khepri_cluster:members(StoreId, #{favor => low_latency})),

    ct:pal("Query nodes before starting database"),
    ?assertEqual(
       {error, noproc},
       khepri_cluster:nodes(StoreId)),
    ?assertEqual(
       {error, noproc},
       khepri_cluster:nodes(StoreId, #{timeout => 1000})),
    ?assertEqual(
       {error, noproc},
       khepri_cluster:nodes(StoreId, #{favor => low_latency})),

    ct:pal("Start database"),
    ?assertEqual(
       {ok, StoreId},
       khepri:start(RaSystem, StoreId)),

    ct:pal("Query members after starting database"),
    ?assertEqual(
       {ok, [{StoreId, Node}]},
       khepri_cluster:members(StoreId)),
    ?assertEqual(
       {ok, [{StoreId, Node}]},
       khepri_cluster:members(StoreId, #{timeout => 5000})),
    ?assertEqual(
       {ok, [{StoreId, Node}]},
       khepri_cluster:members(StoreId, #{favor => low_latency})),

    ct:pal("Query nodes after starting database"),
    ?assertEqual(
       {ok, [Node]},
       khepri_cluster:nodes(StoreId)),
    ?assertEqual(
       {ok, [Node]},
       khepri_cluster:nodes(StoreId, #{timeout => 5000})),
    ?assertEqual(
       {ok, [Node]},
       khepri_cluster:nodes(StoreId, #{favor => low_latency})),

    ct:pal("Stop database"),
    ?assertEqual(
       ok,
       khepri:stop(StoreId)),

    ct:pal("Query members after stopping database"),
    ?assertEqual(
       {error, noproc},
       khepri_cluster:members(StoreId)),
    ?assertEqual(
       {error, noproc},
       khepri_cluster:members(StoreId, #{favor => low_latency})),
    ?assertEqual(
       {error, noproc},
       khepri_cluster:members(StoreId, #{favor => low_latency})),

    ct:pal("Query nodes after stopping database"),
    ?assertEqual(
       {error, noproc},
       khepri_cluster:nodes(StoreId)),
    ?assertEqual(
       {error, noproc},
       khepri_cluster:nodes(StoreId, #{timeout => 1000})),
    ?assertEqual(
       {error, noproc},
       khepri_cluster:nodes(StoreId, #{favor => low_latency})),

    ok.

can_wait_for_leader_with_a_single_node(Config) ->
    RaSystem = helpers:get_ra_system_name(Config),
    StoreId = RaSystem,

    ct:pal("Wait for leader before starting database"),
    ?assertEqual(
       {error, noproc},
       khepri_cluster:wait_for_leader(StoreId)),
    ?assertEqual(
       {error, noproc},
       khepri_cluster:wait_for_leader(StoreId, 2000)),

    ct:pal("Start database and wait for it in parallel"),
    Parent = self(),
    _ = spawn_link(fun() ->
                           timer:sleep(2000),
                           ?assertEqual(
                              {ok, StoreId},
                              khepri:start(RaSystem, StoreId)),
                           erlang:unlink(Parent)
                   end),
    ?assertEqual(
       ok,
       khepri_cluster:wait_for_leader(StoreId, 40000)),

    ct:pal("Stop database"),
    ?assertEqual(
       ok,
       khepri:stop(StoreId)),

    ct:pal("Wait for leader after stopping database"),
    ?assertEqual(
       {error, noproc},
       khepri_cluster:wait_for_leader(StoreId)),
    ?assertEqual(
       {error, noproc},
       khepri_cluster:wait_for_leader(StoreId, 2000)),

    ok.

fail_to_start_with_bad_ra_server_config(Config) ->
    RaSystem = helpers:get_ra_system_name(Config),
    StoreId = RaSystem,

    ct:pal("Start database"),
    Ret1 = try
               khepri:start(RaSystem, #{cluster_name => StoreId,
                                        tick_timeout => not_a_timeout})
           catch
               _Class1:Reason1 ->
                   {'EXIT', Reason1}
           end,
    ct:pal("Return value of khepri:start/2: ~p", [Ret1]),
    ?assert(
       case Ret1 of
           {'EXIT',
            {{{bad_action_from_state_function,
               {{timeout, tick}, not_a_timeout, tick_timeout}},
              _},
             _}} ->
               true;
           {'EXIT',
            {noproc, _}} ->
               true;
           {error, shutdown} ->
               true;
           _ ->
               ct:pal("Unexpected return value:~n~p", [Ret1]),
               false
       end),

    ThisMember = khepri_cluster:this_member(StoreId),
    ok = khepri_cluster:wait_for_ra_server_exit(ThisMember),

    %% The process is restarted by its supervisor. Depending on the timing, we
    %% may get a `noproc' or an exception.
    ct:pal("Database unusable after failing to start it"),
    Ret2 = try
               khepri:get(StoreId, [foo])
           catch
               _Class2:Reason2 ->
                   {'EXIT', Reason2}
           end,
    ct:pal("Return value of khepri:get/2: ~p", [Ret2]),
    ?assert(
       case Ret2 of
           {'EXIT',
            {{{bad_action_from_state_function,
               {{timeout, tick}, not_a_timeout, tick_timeout}},
              _},
             _}} ->
               true;
           {error,
            {{bad_action_from_state_function,
               {{timeout, tick}, not_a_timeout, tick_timeout}},
             _}} ->
               true;
           {error, noproc} ->
               true;
           _ ->
               ct:pal("Unexpected return value:~n~p", [Ret2]),
               false
       end),

    ok.

can_start_a_three_node_cluster(Config) ->
    PropsPerNode = ?config(ra_system_props, Config),
    [Node1, Node2, Node3] = Nodes = maps:keys(PropsPerNode),

    %% We assume all nodes are using the same Ra system name & store ID.
    RaSystem = helpers:get_ra_system_name(Config),
    StoreId = RaSystem,

    ct:pal("Use database before starting it"),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri:put() from node ~s", [Node]),
              ?assertEqual(
                 {error, noproc},
                 helpers:call(
                   Config, Node, khepri, put, [StoreId, [foo], value1])),
              ct:pal("- khepri:get() from node ~s", [Node]),
              ?assertEqual(
                 {error, noproc},
                 helpers:call(Config, Node, khepri, get, [StoreId, [foo]]))
      end, Nodes),

    ct:pal("Start database + cluster nodes"),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri:start() from node ~s", [Node]),
              ?assertEqual(
                 {ok, StoreId},
                 helpers:call(
                   Config, Node, khepri, start, [RaSystem, StoreId]))
      end, Nodes),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri_cluster:join() from node ~s", [Node]),
              ?assertEqual(
                 ok,
                 helpers:call(
                   Config, Node, khepri_cluster, join, [StoreId, Node3]))
      end, [Node1, Node2]),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri_cluster:members() from node ~s", [Node]),
              ExpectedMembers = lists:sort([{StoreId, N} || N <- Nodes]),
              ?assertEqual(
                 ExpectedMembers,
                 begin
                     {ok, M} = helpers:call(Config,
                                 Node,
                                 khepri_cluster, members, [StoreId]),
                     lists:sort(M)
                 end),
              ?assertEqual(
                 ExpectedMembers,
                 begin
                     {ok, LKM} = helpers:call(Config,
                                   Node,
                                   khepri_cluster, members,
                                   [StoreId, #{favor => low_latency}]),
                     lists:sort(LKM)
                 end),

              ExpectedNodes = lists:sort(Nodes),
              ?assertEqual(
                 ExpectedNodes,
                 begin
                     {ok, N} = helpers:call(Config,
                                 Node,
                                 khepri_cluster, nodes, [StoreId]),
                     lists:sort(N)
                 end),
              ?assertEqual(
                 ExpectedNodes,
                 begin
                     {ok, LKN} = helpers:call(Config,
                                   Node,
                                   khepri_cluster, nodes,
                                   [StoreId, #{favor => low_latency}]),
                     lists:sort(LKN)
                 end)
      end, Nodes),

    ct:pal("Use database after starting it"),
    LeaderId1 = helpers:get_leader_in_store(Config, StoreId, Nodes),
    {StoreId, LeaderNode} = LeaderId1,
    [FollowerNode | _] = Nodes -- [LeaderNode],
    ct:pal("- khepri:put() from node ~s", [FollowerNode]),
    ?assertEqual(
       ok,
       helpers:call(
         Config, FollowerNode, khepri, put, [StoreId, [foo], value2])),
    lists:foreach(
      fun(Node) ->
              Options = case Node of
                            LeaderNode -> #{};
                            FollowerNode -> #{};
                            _            -> #{favor => consistency}
                        end,
              ct:pal(
                "- khepri:get() from node ~s; options: ~0p", [Node, Options]),
              ?assertEqual(
                 {ok, value2},
                 helpers:call(
                   Config, Node, khepri, get, [StoreId, [foo], Options]))
      end, Nodes),

    {StoreId, StoppedLeaderNode1} = LeaderId1,
    RunningNodes1 = Nodes -- [StoppedLeaderNode1],

    ct:pal("Stop database on leader node (quorum is maintained)"),
    ?assertEqual(
       ok,
       helpers:call(Config, StoppedLeaderNode1, khepri, stop, [StoreId])),

    ct:pal("Use database having it running on 2 out of 3 nodes"),
    %% We try a put from the stopped leader and it should fail because the
    %% leaderboard on that node is stale.
    ?assertEqual(
       {error, noproc},
       helpers:call(
         Config, StoppedLeaderNode1, khepri, put, [StoreId, [foo], value3])),
    ?assertEqual(
       {error, noproc},
       helpers:call(
         Config, StoppedLeaderNode1, khepri, get, [StoreId, [foo]])),

    %% Querying running nodes should be fine however.
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri:get() from node ~s", [Node]),
              ?assertEqual(
                 {ok, value2},
                 helpers:call(Config, Node, khepri, get, [StoreId, [foo]]))
      end, RunningNodes1),

    %% Likewise, a put from a running node should succeed.
    ?assertEqual(
       ok,
       helpers:call(
         Config, hd(RunningNodes1), khepri, put, [StoreId, [foo], value4])),

    %% The stopped leader should still fail to respond because it is stopped
    %% and again, the leaderboard is stale on this node.
    ?assertEqual(
       {error, noproc},
       helpers:call(
         Config, StoppedLeaderNode1, khepri, get, [StoreId, [foo]])),

    %% Running nodes should see the updated value however.
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri:fence() from node ~s", [Node]),
              ?assertEqual(
                 ok,
                 helpers:call(Config, Node, khepri, fence, [StoreId])),
              ct:pal("- khepri:get() from node ~s", [Node]),
              ?assertEqual(
                 {ok, value4},
                 helpers:call(Config, Node, khepri, get, [StoreId, [foo]]))
      end, RunningNodes1),

    LeaderId2 = helpers:get_leader_in_store(Config, StoreId, RunningNodes1),
    {StoreId, StoppedLeaderNode2} = LeaderId2,
    RunningNodes2 = RunningNodes1 -- [StoppedLeaderNode2],

    ct:pal("Stop database on the new leader node (quorum is lost)"),
    ?assertEqual(
       ok,
       helpers:call(Config, StoppedLeaderNode2, khepri, stop, [StoreId])),

    ct:pal("Use database having it running on 1 out of 3 nodes"),
    %% We try a put from the second old leader and it should fail.
    ?assertEqual(
       {error, noproc},
       helpers:call(
         Config, StoppedLeaderNode2, khepri, put, [StoreId, [foo], value5])),

    %% The last running node should fail to respond as well because the quorum
    %% is lost.
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri:get() from node ~s", [Node]),
              ?assertEqual(
                 {error, timeout},
                 helpers:call(Config,
                   Node, khepri, get,
                   [StoreId, [foo], #{favor => consistency}]))
      end, RunningNodes2),

    ok.

can_join_several_times_a_three_node_cluster(Config) ->
    PropsPerNode = ?config(ra_system_props, Config),
    [Node1, Node2, Node3] = Nodes = maps:keys(PropsPerNode),

    %% We assume all nodes are using the same Ra system name & store ID.
    RaSystem = helpers:get_ra_system_name(Config),
    StoreId = RaSystem,

    ct:pal("Start database + cluster nodes"),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri:start() from node ~s", [Node]),
              ?assertEqual(
                 {ok, StoreId},
                 helpers:call(
                   Config, Node, khepri, start, [RaSystem, StoreId]))
      end, Nodes),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri_cluster:join() from node ~s", [Node]),
              ?assertEqual(
                 ok,
                 helpers:call(
                   Config, Node, khepri_cluster, join, [StoreId, Node3]))
      end, [Node1, Node2]),

    ct:pal("Use database after starting it"),
    LeaderId1 = helpers:get_leader_in_store(Config, StoreId, Nodes),
    {StoreId, LeaderNode} = LeaderId1,
    [FollowerNode | _] = Nodes -- [LeaderNode],
    ct:pal("- khepri:put() from node ~s", [FollowerNode]),
    ?assertEqual(
       ok,
       helpers:call(
         Config, FollowerNode, khepri, put, [StoreId, [foo], value1])),
    lists:foreach(
      fun(Node) ->
              Options = case Node of
                            LeaderNode   -> #{};
                            FollowerNode -> #{};
                            _            -> #{favor => consistency}
                        end,
              ct:pal(
                "- khepri:get() from node ~s; options: ~0p", [Node, Options]),
              ?assertEqual(
                 {ok, value1},
                 helpers:call(
                   Config, Node, khepri, get, [StoreId, [foo], Options]))
      end, Nodes),

    {StoreId, LeaderNode1} = LeaderId1,
    OtherNodes1 = Nodes -- [LeaderNode1],

    ct:pal("Make leader node join the cluster again"),
    ?assertEqual(
       ok,
       helpers:call(Config,
         LeaderNode1, khepri_cluster, join, [StoreId, hd(OtherNodes1)])),

    ct:pal("Use database after recreating the cluster"),
    ?assertEqual(
       ok,
       helpers:call(
         Config, LeaderNode1, khepri, put, [StoreId, [foo], value2])),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri:get() from node ~s", [Node]),
              ?assertEqual(
                 {ok, value2},
                 helpers:call(Config,
                   Node, khepri, get,
                   [StoreId, [foo], #{favor => consistency}]))
      end, Nodes),

    ok.

can_rejoin_after_a_reset_in_a_three_node_cluster(Config) ->
    PropsPerNode = ?config(ra_system_props, Config),
    [Node1, Node2, Node3] = Nodes = maps:keys(PropsPerNode),

    %% We assume all nodes are using the same Ra system name & store ID.
    RaSystem = helpers:get_ra_system_name(Config),
    StoreId = RaSystem,

    ct:pal("Start database + cluster nodes"),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri:start() from node ~s", [Node]),
              ?assertEqual(
                 {ok, StoreId},
                 helpers:call(
                   Config, Node, khepri, start, [RaSystem, StoreId]))
      end, Nodes),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri_cluster:join() from node ~s", [Node]),
              ?assertEqual(
                 ok,
                 helpers:call(
                   Config, Node, khepri_cluster, join, [StoreId, Node3]))
      end, [Node1, Node2]),

    ct:pal("Use database after starting it"),
    LeaderId1 = helpers:get_leader_in_store(Config, StoreId, Nodes),
    {StoreId, LeaderNode} = LeaderId1,
    [FollowerNode | _] = Nodes -- [LeaderNode],
    ct:pal("- khepri:put() from node ~s", [FollowerNode]),
    ?assertEqual(
       ok,
       helpers:call(
         Config, FollowerNode, khepri, put, [StoreId, [foo], value1])),
    lists:foreach(
      fun(Node) ->
              Options = case Node of
                            LeaderNode -> #{};
                            FollowerNode -> #{};
                            _            -> #{favor => consistency}
                        end,
              ct:pal(
                "- khepri:get() from node ~s; options: ~0p", [Node, Options]),
              ?assertEqual(
                 {ok, value1},
                 helpers:call(
                   Config, Node, khepri, get, [StoreId, [foo], Options]))
      end, Nodes),

    {StoreId, LeaderNode1} = LeaderId1,
    OtherNodes1 = Nodes -- [LeaderNode1],

    ct:pal("Stop and reset leader node"),
    ?assertEqual(
       ok,
       helpers:call(Config,
         LeaderNode1, khepri, stop, [StoreId])),
    #{props := Props} = maps:get(LeaderNode1, PropsPerNode),
    ?assertMatch(
       ok,
       helpers:call(Config, LeaderNode1, helpers, stop_ra_system, [Props])),

    %% Wait for a new leader to be elected among the remaining members.
    NewLeader = helpers:get_leader_in_store(Config, StoreId, OtherNodes1),
    ?assertNotEqual(LeaderId1, NewLeader),

    %% The following helpers:call removes the existing data directory.
    ?assertMatch(
       #{},
       helpers:call(
         Config, LeaderNode1, helpers, start_ra_system, [RaSystem])),
    ?assertEqual(
       {ok, StoreId},
       helpers:call(Config, LeaderNode1, khepri, start, [RaSystem, StoreId])),

    ct:pal("Make leader node join the cluster again"),
    ?assertEqual(
       ok,
       helpers:call(Config,
         LeaderNode1, khepri_cluster, join, [StoreId, hd(OtherNodes1)])),

    ct:pal("Use database after recreating the cluster"),
    ?assertEqual(
       ok,
       helpers:call(
         Config, LeaderNode1, khepri, put, [StoreId, [foo], value2])),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri:fence() from node ~s", [Node]),
              ?assertEqual(
                 ok,
                 helpers:call(Config, Node, khepri, fence, [StoreId])),
              ct:pal("- khepri:get() from node ~s", [Node]),
              ?assertEqual(
                 {ok, value2},
                 helpers:call(Config, Node, khepri, get, [StoreId, [foo]]))
      end, Nodes),

    ok.

can_repair_an_implitcly_restarted_store(Config) ->
    PropsPerNode = ?config(ra_system_props, Config),
    [Node1, Node2, Node3] = Nodes = maps:keys(PropsPerNode),

    %% We assume all nodes are using the same Ra system name & store ID.
    RaSystem = helpers:get_ra_system_name(Config),
    StoreId = RaSystem,

    ct:pal("Start database + cluster nodes"),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri:start() from node ~s", [Node]),
              ?assertEqual(
                 {ok, StoreId},
                 helpers:call(
                   Config, Node, khepri, start, [RaSystem, StoreId]))
      end, Nodes),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri_cluster:join() from node ~s", [Node]),
              ?assertEqual(
                 ok,
                 helpers:call(
                   Config, Node, khepri_cluster, join, [StoreId, Node3]))
      end, [Node1, Node2]),

    ct:pal("Use database after starting it"),
    LeaderId1 = helpers:get_leader_in_store(Config, StoreId, Nodes),
    {StoreId, LeaderNode} = LeaderId1,
    [FollowerNode | _] = Nodes -- [LeaderNode],
    ct:pal("- khepri:put() from node ~s", [FollowerNode]),
    ?assertEqual(
       ok,
       helpers:call(
         Config, FollowerNode, khepri, put, [StoreId, [foo], value1])),
    lists:foreach(
      fun(Node) ->
              Options = case Node of
                            LeaderNode -> #{};
                            FollowerNode -> #{};
                            _            -> #{favor => consistency}
                        end,
              ct:pal(
                "- khepri:get() from node ~s; options: ~0p", [Node, Options]),
              ?assertEqual(
                 {ok, value1},
                 helpers:call(
                   Config, Node, khepri, get, [StoreId, [foo], Options]))
      end, Nodes),

    {StoreId, LeaderNode1} = LeaderId1,
    OtherNodes1 = Nodes -- [LeaderNode1],

    ct:pal("Trigger a crash and restart of the Ra server during Khepri reset"),
    _ = helpers:call(
          Config, LeaderNode1, meck, new, [ra, [passthrough, no_link]]),
    _ = helpers:call(
          Config, LeaderNode1, meck, expect,
          [ra, remove_member,
           fun
               (ThisMember, ThisMember, Timeout) ->
                   %% We trigger a crash the first time
                   %% `reset_locally_and_join_locked()' is called only.
                   Key = ?FUNCTION_NAME,
                   case persistent_term:get(Key, undefined) of
                       undefined ->
                           try
                               %% To trigger a crash, we send an invalid
                               %% `#append_entries_rpc{}' to the Ra server.
                               _ = gen_statem:call(
                                     StoreId,
                                     #append_entries_rpc{
                                        term = 1,
                                        leader_id = {name, node()},
                                        leader_commit = 1,
                                        prev_log_index = 1,
                                        prev_log_term = 1}),
                               ok
                           catch
                               _:_:_ ->
                                   ok
                           end,
                           persistent_term:put(Key, done),
                           %% We then return an error to simulate the fact that
                           %% the local reset happened after the crash but
                           %% before the supervisor restarted the Ra server.
                           {error, noproc};
                       done ->
                           meck:passthrough(
                             [ThisMember, ThisMember, Timeout])
                   end;
               (RemoteMember, ThisMember, Timeout) ->
                   meck:passthrough(
                     [RemoteMember, ThisMember, Timeout])
           end]),
    _ = helpers:call(Config, LeaderNode1, meck, validate, [ra]),
    try
        ct:pal("Make leader node join the cluster again; expect success"),
        ?assertEqual(
           ok,
           helpers:call(
             Config, LeaderNode1,
             khepri_cluster, join, [StoreId, hd(OtherNodes1), 30000]))
    after
        _ = helpers:call(Config, LeaderNode1, meck, unload, [ra])
    end,

    ct:pal("Use database after recreating the cluster"),
    ?assertEqual(
       {ok, #{[foo] => #{data => value1,
                         payload_version => 2}}},
       helpers:call(
         Config, LeaderNode1, khepri_adv, put, [StoreId, [foo], value2])),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri:fence() from node ~s", [Node]),
              ?assertEqual(
                 ok,
                 helpers:call(Config, Node, khepri, fence, [StoreId])),
              ct:pal("- khepri:get() from node ~s", [Node]),
              ?assertEqual(
                 {ok, value2},
                 helpers:call(Config, Node, khepri, get, [StoreId, [foo]]))
      end, Nodes),

    ok.

can_restart_nodes_in_a_three_node_cluster(Config) ->
    PropsPerNode = ?config(ra_system_props, Config),
    [Node1, Node2, Node3] = Nodes = maps:keys(PropsPerNode),

    %% We assume all nodes are using the same Ra system name & store ID.
    RaSystem = helpers:get_ra_system_name(Config),
    StoreId = RaSystem,
    RaServerConfig = #{cluster_name => StoreId},

    ct:pal("Start database + cluster nodes"),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri:start() from node ~s", [Node]),
              ?assertEqual(
                 {ok, StoreId},
                 helpers:call(
                   Config, Node, khepri, start, [RaSystem, RaServerConfig]))
      end, Nodes),
    %% This (gratuitous) restart of Khepri stores is to ensure the remembered
    %% `RaServerConfig' contains everything we need in `join()' later. Indeed,
    %% `join()' calls `do_start_server()' which assumes the presence of some
    %% keys in `RaServerConfig'.
    lists:foreach(
      fun(Node) ->
              ct:pal("- Restart Khepri store on node ~s", [Node]),
              ?assertEqual(
                 ok,
                 helpers:call(Config, Node, khepri, stop, [StoreId])),
              ?assertEqual(
                 {ok, StoreId},
                 helpers:call(
                   Config, Node, khepri, start, [RaSystem, RaServerConfig]))
      end, Nodes),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri_cluster:join() from node ~s", [Node]),
              ?assertEqual(
                 ok,
                 helpers:call(
                   Config, Node, khepri_cluster, join, [StoreId, Node3]))
      end, [Node1, Node2]),

    ct:pal("Use database after starting it"),
    LeaderId1 = helpers:get_leader_in_store(Config, StoreId, Nodes),
    {StoreId, LeaderNode} = LeaderId1,
    [FollowerNode | _] = Nodes -- [LeaderNode],
    ct:pal("- khepri:put() from node ~s", [FollowerNode]),
    ?assertEqual(
       ok,
       helpers:call(
         Config, FollowerNode, khepri, put, [StoreId, [foo], value1])),
    lists:foreach(
      fun(Node) ->
              Options = case Node of
                            LeaderNode   -> #{};
                            FollowerNode -> #{};
                            _            -> #{favor => consistency}
                        end,
              ct:pal(
                "- khepri:get() from node ~s; options: ~0p", [Node, Options]),
              ?assertEqual(
                 {ok, value1},
                 helpers:call(
                   Config, Node, khepri, get, [StoreId, [foo], Options]))
      end, Nodes),
    lists:foreach(
      fun(Node) ->
              ct:pal(
                "- khepri:fence() from node ~s", [Node]),
              ?assertEqual(
                 ok,
                 helpers:call(Config, Node, khepri, fence, [StoreId]))
      end, Nodes),

    %% Stop the current leader.
    {StoreId, StoppedLeaderNode1} = LeaderId1,
    RunningNodes1 = Nodes -- [StoppedLeaderNode1],

    ct:pal(
      "Stop database on leader node ~s (quorum is maintained)",
      [StoppedLeaderNode1]),
    ?assertEqual(
       ok,
       helpers:call(Config, StoppedLeaderNode1, khepri, stop, [StoreId])),

    %% Stop the next elected leader.
    LeaderId2 = helpers:get_leader_in_store(Config, StoreId, RunningNodes1),
    ?assertNotEqual(LeaderId1, LeaderId2),
    {StoreId, StoppedLeaderNode2} = LeaderId2,
    RunningNodes2 = RunningNodes1 -- [StoppedLeaderNode2],

    ct:pal(
      "Stop database on the new leader node ~s (quorum is lost)",
      [StoppedLeaderNode2]),
    ?assertEqual(
       ok,
       helpers:call(Config, StoppedLeaderNode2, khepri, stop, [StoreId])),

    ct:pal(
      "Restart database on node ~s (quorum is restored)",
      [StoppedLeaderNode1]),
    ?assertEqual(
       {ok, StoreId},
       helpers:call(Config,
         StoppedLeaderNode1, khepri, start, [RaSystem, RaServerConfig])),
    RunningNodes3 = RunningNodes2 ++ [StoppedLeaderNode1],

    ct:pal("Use database after having it running on 2 out of 3 nodes"),
    %% We try a put from the stopped leader and it should fail because the
    %% leaderboard on that node is stale.
    ?assertEqual(
       {error, noproc},
       helpers:call(
         Config, StoppedLeaderNode2, khepri, put, [StoreId, [foo], value2])),
    ?assertEqual(
       {error, noproc},
       helpers:call(
         Config, StoppedLeaderNode2, khepri, get, [StoreId, [foo]])),

    %% Querying running nodes should be fine however.
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri:get() from node ~s", [Node]),
              ?assertEqual(
                 {ok, value1},
                 helpers:call(Config, Node, khepri, get, [StoreId, [foo]]))
      end, RunningNodes3),

    %% Likewise, a put from a running node should succeed.
    ?assertEqual(
       ok,
       helpers:call(
         Config, hd(RunningNodes3), khepri, put, [StoreId, [foo], value3])),

    %% The stopped leader should still fail to respond because it is stopped
    %% and again, the leaderboard is stale on this node.
    ?assertEqual(
       {error, noproc},
       helpers:call(
         Config, StoppedLeaderNode2, khepri, get, [StoreId, [foo]])),

    %% Running nodes should see the updated value however.
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri:fence() from node ~s", [Node]),
              ?assertEqual(
                 ok,
                 helpers:call(Config, Node, khepri, fence, [StoreId])),
              ct:pal("- khepri:get() from node ~s", [Node]),
              ?assertEqual(
                 {ok, value3},
                 helpers:call(Config, Node, khepri, get, [StoreId, [foo]]))
      end, RunningNodes3),

    ok.

handle_leader_down_on_three_node_cluster_command(Config) ->
    PropsPerNode = ?config(ra_system_props, Config),
    PeerPerNode = ?config(peer_nodes, Config),
    [Node1, Node2, Node3] = Nodes = maps:keys(PropsPerNode),

    %% We assume all nodes are using the same Ra system name & store ID.
    RaSystem = helpers:get_ra_system_name(Config),
    StoreId = RaSystem,
    RaServerConfig = #{cluster_name => StoreId},

    ct:pal("Start database + cluster nodes"),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri:start() from node ~s", [Node]),
              ?assertEqual(
                 {ok, StoreId},
                 helpers:call(
                   Config, Node, khepri, start, [RaSystem, RaServerConfig]))
      end, Nodes),
    %% This (gratuitous) restart of Khepri stores is to ensure the remembered
    %% `RaServerConfig' contains everything we need in `join()' later. Indeed,
    %% `join()' calls `do_start_server()' which assumes the presence of some
    %% keys in `RaServerConfig'.
    lists:foreach(
      fun(Node) ->
              ct:pal("- Restart Khepri store on node ~s", [Node]),
              ?assertEqual(
                 ok,
                 helpers:call(Config, Node, khepri, stop, [StoreId])),
              ?assertEqual(
                 {ok, StoreId},
                 helpers:call(
                   Config, Node, khepri, start, [RaSystem, RaServerConfig]))
      end, Nodes),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri_cluster:join() from node ~s", [Node]),
              ?assertEqual(
                 ok,
                 helpers:call(
                   Config, Node, khepri_cluster, join, [StoreId, Node3]))
      end, [Node1, Node2]),

    ct:pal("Use database after starting it"),
    LeaderId1 = helpers:get_leader_in_store(Config, StoreId, Nodes),
    {StoreId, LeaderNode} = LeaderId1,
    [FollowerNode | _] = Nodes -- [LeaderNode],
    ct:pal("- khepri:put() from node ~s", [FollowerNode]),
    ?assertEqual(
       ok,
       helpers:call(
         Config, FollowerNode, khepri, put, [StoreId, [foo], value1])),
    lists:foreach(
      fun(Node) ->
              Options = case Node of
                            LeaderNode -> #{};
                            FollowerNode -> #{};
                            _            -> #{favor => consistency}
                        end,
              ct:pal(
                "- khepri:get() from node ~s; options: ~0p", [Node, Options]),
              ?assertEqual(
                 {ok, value1},
                 helpers:call(
                   Config, Node, khepri, get, [StoreId, [foo], Options]))
      end, Nodes),

    %% Stop the current leader.
    {StoreId, StoppedLeaderNode1} = LeaderId1,
    RunningNodes1 = Nodes -- [StoppedLeaderNode1],
    Peer = proplists:get_value(StoppedLeaderNode1, PeerPerNode),

    ct:pal(
      "Stop database on leader node ~s (quorum is maintained)",
      [StoppedLeaderNode1]),
    ?assertEqual(ok, helpers:stop_erlang_node(StoppedLeaderNode1, Peer)),

    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri:put() in node ~s", [Node]),
              ?assertMatch(
                 ok,
                 helpers:call(
                   Config, Node, khepri, put, [StoreId, [foo], value1]))
      end, RunningNodes1),
    ok.

handle_leader_down_on_three_node_cluster_response(Config) ->
    PropsPerNode = ?config(ra_system_props, Config),
    PeerPerNode = ?config(peer_nodes, Config),
    [Node1, Node2, Node3] = Nodes = maps:keys(PropsPerNode),

    %% We assume all nodes are using the same Ra system name & store ID.
    RaSystem = helpers:get_ra_system_name(Config),
    StoreId = RaSystem,
    RaServerConfig = #{cluster_name => StoreId},

    ct:pal("Start database + cluster nodes"),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri:start() from node ~s", [Node]),
              ?assertEqual(
                 {ok, StoreId},
                 helpers:call(
                   Config, Node, khepri, start, [RaSystem, RaServerConfig]))
      end, Nodes),
    %% This (gratuitous) restart of Khepri stores is to ensure the remembered
    %% `RaServerConfig' contains everything we need in `join()' later. Indeed,
    %% `join()' calls `do_start_server()' which assumes the presence of some
    %% keys in `RaServerConfig'.
    lists:foreach(
      fun(Node) ->
              ct:pal("- Restart Khepri store on node ~s", [Node]),
              ?assertEqual(
                 ok,
                 helpers:call(Config, Node, khepri, stop, [StoreId])),
              ?assertEqual(
                 {ok, StoreId},
                 helpers:call(
                   Config, Node, khepri, start, [RaSystem, RaServerConfig]))
      end, Nodes),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri_cluster:join() from node ~s", [Node]),
              ?assertEqual(
                 ok,
                 helpers:call(
                   Config, Node, khepri_cluster, join, [StoreId, Node3]))
      end, [Node1, Node2]),

    ct:pal("Use database after starting it"),
    LeaderId1 = helpers:get_leader_in_store(Config, StoreId, Nodes),
    {StoreId, LeaderNode} = LeaderId1,
    [FollowerNode | _] = Nodes -- [LeaderNode],
    ct:pal("- khepri:put() from node ~s", [FollowerNode]),
    ?assertEqual(
       ok,
       helpers:call(
         Config, FollowerNode, khepri, put, [StoreId, [foo], value1])),
    lists:foreach(
      fun(Node) ->
              Options = case Node of
                            LeaderNode -> #{};
                            FollowerNode -> #{};
                            _            -> #{favor => consistency}
                        end,
              ct:pal(
                "- khepri:get() from node ~s; options: ~0p", [Node, Options]),
              ?assertEqual(
                 {ok, value1},
                 helpers:call(
                   Config, Node, khepri, get, [StoreId, [foo], Options]))
      end, Nodes),

    %% Stop the current leader.
    {StoreId, StoppedLeaderNode1} = LeaderId1,
    RunningNodes1 = Nodes -- [StoppedLeaderNode1],
    Peer = proplists:get_value(StoppedLeaderNode1, PeerPerNode),

    ct:pal(
      "Stop database on leader node ~s (quorum is maintained)",
      [StoppedLeaderNode1]),
    ?assertEqual(ok, helpers:stop_erlang_node(StoppedLeaderNode1, Peer)),

    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri:get() from node ~s", [Node]),
              ?assertEqual(
                 {ok, value1},
                 helpers:call(Config, Node, khepri, get, [StoreId, [foo]]))
      end, RunningNodes1),
    ok.

can_reset_a_cluster_member(Config) ->
    PropsPerNode = ?config(ra_system_props, Config),
    [Node1, Node2, Node3] = Nodes = maps:keys(PropsPerNode),

    %% We assume all nodes are using the same Ra system name & store ID.
    RaSystem = helpers:get_ra_system_name(Config),
    StoreId = RaSystem,

    ct:pal("Start database + cluster nodes"),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri:start() from node ~s", [Node]),
              ?assertEqual(
                 {ok, StoreId},
                 helpers:call(
                   Config, Node, khepri, start, [RaSystem, StoreId]))
      end, Nodes),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri_cluster:join() from node ~s", [Node]),
              ?assertEqual(
                 ok,
                 helpers:call(
                   Config, Node, khepri_cluster, join, [StoreId, Node3]))
      end, [Node1, Node2]),

    ct:pal("Check membership on all nodes"),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri_cluster:nodes() from node ~s", [Node]),
              ?assertEqual(
                 lists:sort(Nodes),
                 begin
                     {ok, N} = helpers:call(Config,
                                 Node,
                                 khepri_cluster, nodes, [StoreId]),
                     lists:sort(N)
                 end)
      end, Nodes),

    %% Reset the current leader.
    LeaderId1 = helpers:get_leader_in_store(Config, StoreId, Nodes),
    {StoreId, StoppedLeaderNode1} = LeaderId1,
    RunningNodes1 = Nodes -- [StoppedLeaderNode1],

    ct:pal(
      "Reset database on leader node ~s",
      [StoppedLeaderNode1]),
    ?assertEqual(
       ok,
       helpers:call(
         Config, StoppedLeaderNode1, khepri_cluster, reset, [StoreId])),

    ct:pal("Check membership on remaining nodes"),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri_cluster:nodes() from node ~s", [Node]),
              ?assertEqual(
                 lists:sort(RunningNodes1),
                 begin
                     {ok, N} = helpers:call(Config,
                                 Node,
                                 khepri_cluster, nodes, [StoreId]),
                     lists:sort(N)
                 end)
      end, RunningNodes1),

    ok.

can_query_members_with_a_three_node_cluster(Config) ->
    PropsPerNode = ?config(ra_system_props, Config),
    PeerPerNode = ?config(peer_nodes, Config),
    [Node1, Node2, Node3] = Nodes = lists:sort(maps:keys(PropsPerNode)),

    %% We assume all nodes are using the same Ra system name & store ID.
    RaSystem = helpers:get_ra_system_name(Config),
    StoreId = RaSystem,

    ct:pal("Query members before starting database"),
    lists:foreach(
      fun(Node) ->
              ?assertEqual(
                 {error, noproc},
                 helpers:call(
                   Config, Node, khepri_cluster, members, [StoreId])),
              ?assertEqual(
                 {error, noproc},
                 helpers:call(Config,
                   Node,
                   khepri_cluster, members, [StoreId, #{timeout => 1000}])),
              ?assertEqual(
                 {error, noproc},
                 helpers:call(Config,
                   Node,
                   khepri_cluster, members,
                   [StoreId, #{favor => low_latency}]))
      end, Nodes),

    ct:pal("Query nodes before starting database"),
    lists:foreach(
      fun(Node) ->
              ?assertEqual(
                 {error, noproc},
                 helpers:call(Config, Node, khepri_cluster, nodes, [StoreId])),
              ?assertEqual(
                 {error, noproc},
                 helpers:call(Config,
                   Node,
                   khepri_cluster, nodes, [StoreId, #{timeout => 1000}])),
              ?assertEqual(
                 {error, noproc},
                 helpers:call(Config,
                   Node,
                   khepri_cluster, nodes, [StoreId, #{favor => low_latency}]))
      end, Nodes),

    ct:pal("Start database + cluster nodes"),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri:start() from node ~s", [Node]),
              ?assertEqual(
                 {ok, StoreId},
                 helpers:call(
                   Config, Node, khepri, start, [RaSystem, StoreId]))
      end, Nodes),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri_cluster:join() from node ~s", [Node]),
              ?assertEqual(
                 ok,
                 helpers:call(
                   Config, Node, khepri_cluster, join, [StoreId, Node3]))
      end, [Node1, Node2]),

    ct:pal("Query members after starting database"),
    lists:foreach(
      fun(Node) ->
              ?assertEqual(
                 {ok, [{StoreId, N} || N <- Nodes]},
                 helpers:call(
                   Config, Node, khepri_cluster, members, [StoreId])),
              ?assertEqual(
                 {ok, [{StoreId, N} || N <- Nodes]},
                 helpers:call(Config,
                   Node,
                   khepri_cluster, members, [StoreId, #{timeout => 5000}])),
              ?assertEqual(
                 {ok, [{StoreId, N} || N <- Nodes]},
                 helpers:call(Config,
                   Node,
                   khepri_cluster, members,
                   [StoreId, #{favor => low_latency}]))
      end, Nodes),

    ct:pal("Query nodes after starting database"),
    lists:foreach(
      fun(Node) ->
              ?assertEqual(
                 {ok, Nodes},
                 helpers:call(Config, Node, khepri_cluster, nodes, [StoreId])),
              ?assertEqual(
                 {ok, Nodes},
                 helpers:call(Config,
                   Node,
                   khepri_cluster, nodes, [StoreId, #{timeout => 5000}])),
              ?assertEqual(
                 {ok, Nodes},
                 helpers:call(Config,
                   Node,
                   khepri_cluster, nodes, [StoreId, #{favor => low_latency}]))
      end, Nodes),

    LeaderId1 = helpers:get_leader_in_store(Config, StoreId, Nodes),
    {StoreId, LeaderNode1} = LeaderId1,
    ct:pal("Stop node ~s", [LeaderNode1]),
    LeaderPeer1 = proplists:get_value(LeaderNode1, PeerPerNode),
    ?assertEqual(ok, helpers:stop_erlang_node(LeaderNode1, LeaderPeer1)),

    ct:pal("Query members after stopping node ~s", [LeaderNode1]),
    LeftNodes1 = Nodes -- [LeaderNode1],
    lists:foreach(
      fun(Node) ->
              ?assertEqual(
                 {ok, Nodes},
                 helpers:call(Config, Node, khepri_cluster, nodes, [StoreId])),
              ?assertEqual(
                 {ok, Nodes},
                 helpers:call(Config,
                   Node,
                   khepri_cluster, nodes, [StoreId, #{timeout => 5000}])),
              ?assertEqual(
                 {ok, Nodes},
                 helpers:call(Config,
                   Node,
                   khepri_cluster, nodes, [StoreId, #{favor => low_latency}]))
      end, LeftNodes1),

    LeaderId2 = helpers:get_leader_in_store(Config, StoreId, LeftNodes1),
    {StoreId, LeaderNode2} = LeaderId2,
    ct:pal("Stop node ~s", [LeaderNode2]),
    LeaderPeer2 = proplists:get_value(LeaderNode2, PeerPerNode),
    ?assertEqual(ok, helpers:stop_erlang_node(LeaderNode2, LeaderPeer2)),

    ct:pal("Query members after stopping node ~s", [LeaderNode2]),
    LeftNodes2 = LeftNodes1 -- [LeaderNode2],
    lists:foreach(
      fun(Node) ->
              ?assertEqual(
                 {error, timeout},
                 helpers:call(
                   Config, Node, khepri_cluster, members, [StoreId])),
              ?assertEqual(
                 {error, timeout},
                 helpers:call(Config,
                   Node,
                   khepri_cluster, members, [StoreId, #{timeout => 1000}])),
              ?assertEqual(
                 {ok, [{StoreId, N} || N <- Nodes]},
                 helpers:call(Config,
                   Node,
                   khepri_cluster, members,
                   [StoreId, #{favor => low_latency}]))
      end, LeftNodes2),

    ct:pal("Query nodes after stopping node ~s", [LeaderNode2]),
    lists:foreach(
      fun(Node) ->
              ?assertEqual(
                 {error, timeout},
                 helpers:call(Config, Node, khepri_cluster, nodes, [StoreId])),
              ?assertEqual(
                 {error, timeout},
                 helpers:call(Config,
                   Node,
                   khepri_cluster, nodes, [StoreId, #{timeout => 1000}])),
              ?assertEqual(
                 {ok, Nodes},
                 helpers:call(Config,
                   Node,
                   khepri_cluster, nodes, [StoreId, #{favor => low_latency}]))
      end, LeftNodes2),

    ct:pal("Fence after stopping node ~s", [LeaderNode2]),
    lists:foreach(
      fun(Node) ->
              ?assertEqual(
                 {error, timeout},
                 helpers:call(Config, Node, khepri, fence, [StoreId, 1000]))
      end, LeftNodes2),

    ok.

can_wait_for_leader_with_a_three_node_cluster(Config) ->
    PropsPerNode = ?config(ra_system_props, Config),
    PeerPerNode = ?config(peer_nodes, Config),
    [Node1, Node2, Node3] = Nodes = lists:sort(maps:keys(PropsPerNode)),

    %% We assume all nodes are using the same Ra system name & store ID.
    RaSystem = helpers:get_ra_system_name(Config),
    StoreId = RaSystem,

    ct:pal("Wait for leader before starting database"),
    lists:foreach(
      fun(Node) ->
              ?assertEqual(
                 {error, noproc},
                 helpers:call(Config,
                   Node, khepri_cluster, wait_for_leader, [StoreId])),
              ?assertEqual(
                 {error, noproc},
                 helpers:call(Config,
                   Node, khepri_cluster, wait_for_leader, [StoreId, 1000]))
      end, Nodes),

    ct:pal("Start database + cluster nodes"),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri:start() from node ~s", [Node]),
              ?assertEqual(
                 {ok, StoreId},
                 helpers:call(
                   Config, Node, khepri, start, [RaSystem, StoreId]))
      end, Nodes),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri_cluster:join() from node ~s", [Node]),
              ?assertEqual(
                 ok,
                 helpers:call(
                   Config, Node, khepri_cluster, join, [StoreId, Node3]))
      end, [Node1, Node2]),

    ct:pal("Wait for leader after starting database"),
    lists:foreach(
      fun(Node) ->
              ?assertEqual(
                 ok,
                 helpers:call(Config,
                   Node, khepri_cluster, wait_for_leader, [StoreId])),
              ?assertEqual(
                 ok,
                 helpers:call(Config,
                   Node, khepri_cluster, wait_for_leader, [StoreId, 5000]))
      end, Nodes),

    LeaderId1 = helpers:get_leader_in_store(Config, StoreId, Nodes),
    {StoreId, LeaderNode1} = LeaderId1,
    ct:pal("Stop node ~s", [LeaderNode1]),
    LeaderPeer1 = proplists:get_value(LeaderNode1, PeerPerNode),
    ?assertEqual(ok, helpers:stop_erlang_node(LeaderNode1, LeaderPeer1)),

    ct:pal("Wait for leader after stopping leader"),
    LeftNodes1 = Nodes -- [LeaderNode1],
    lists:foreach(
      fun(Node) ->
              ?assertEqual(
                 ok,
                 helpers:call(Config,
                   Node, khepri_cluster, wait_for_leader, [StoreId])),
              ?assertEqual(
                 ok,
                 helpers:call(Config,
                   Node, khepri_cluster, wait_for_leader, [StoreId, 5000]))
      end, LeftNodes1),

    lists:foreach(
      fun(Node) ->
              ct:pal("Stop node ~s", [Node]),
              ?assertEqual(
                 ok,
                 helpers:call(Config, Node, khepri, stop, [StoreId]))
      end, LeftNodes1),

    ct:pal("Wait for leader after stopping database"),
    lists:foreach(
      fun(Node) ->
              ?assertEqual(
                 {error, noproc},
                 helpers:call(Config,
                   Node, khepri_cluster, wait_for_leader, [StoreId])),
              ?assertEqual(
                 {error, noproc},
                 helpers:call(Config,
                   Node, khepri_cluster, wait_for_leader, [StoreId, 1000]))
      end, LeftNodes1),

    ok.

can_start_cluster_using_initial_members_1(Config) ->
    PropsPerNode = ?config(ra_system_props, Config),
    Nodes = maps:keys(PropsPerNode),

    %% We assume all nodes are using the same Ra system name & store ID.
    RaSystem = helpers:get_ra_system_name(Config),
    StoreId = RaSystem,

    InitialMembers = [{StoreId, Node} || Node <- Nodes],

    ct:pal("Start a cluster"),
    [_Node1, Node2, _Node3] = Nodes,
    ?assertEqual(
       {ok, StoreId},
       helpers:call(
         Config, Node2,
         khepri, start, [RaSystem, #{cluster_name => StoreId,
                                     initial_members => InitialMembers}])),

    ?assertEqual(
       ok,
       helpers:call(
         Config, Node2,
         khepri_cluster, wait_for_leader, [StoreId])),

    ct:pal("Verify that the cluster was correctly formed"),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri_cluster:members() from node ~s", [Node]),
              ?assertEqual(
                 {ok, InitialMembers},
                 helpers:call(
                   Config, Node,
                   khepri_cluster, members, [StoreId]))
      end, Nodes),

    ok.

can_start_cluster_using_initial_members_2(Config) ->
    PropsPerNode = ?config(ra_system_props, Config),
    [Node1 | RunningNodes] = Nodes = maps:keys(PropsPerNode),

    %% We assume all nodes are using the same Ra system name & store ID.
    RaSystem = helpers:get_ra_system_name(Config),
    StoreId = RaSystem,

    InitialMembers1 = [{StoreId, Node} || Node <- RunningNodes],

    ct:pal("Start a 2-node cluster"),
    [Node2, _Node3] = RunningNodes,
    ?assertEqual(
       {ok, StoreId},
       helpers:call(
         Config, Node2,
         khepri, start, [RaSystem, #{cluster_name => StoreId,
                                     initial_members => InitialMembers1}])),

    ?assertEqual(
       ok,
       helpers:call(
         Config, Node2,
         khepri_cluster, wait_for_leader, [StoreId])),

    ct:pal("Verify that the cluster was correctly formed"),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri_cluster:members() from node ~s", [Node]),
              ?assertEqual(
                 {ok, InitialMembers1},
                 helpers:call(
                   Config, Node,
                   khepri_cluster, members, [StoreId]))
      end, RunningNodes),

    ct:pal("Start a 3-node cluster (with an existing 2-node cluster)"),
    InitialMembers2 = [{StoreId, Node} || Node <- Nodes],
    ?assertEqual(
       {ok, StoreId},
       helpers:call(
         Config, Node1,
         khepri, start, [RaSystem, #{cluster_name => StoreId,
                                     initial_members => InitialMembers2}])),

    ct:pal("Verify that the cluster was correctly expanded"),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri_cluster:members() from node ~s", [Node]),
              ?assertEqual(
                 {ok, InitialMembers2},
                 helpers:call(
                   Config, Node,
                   khepri_cluster, members, [StoreId]))
      end, Nodes),

    ok.

an_empty_initial_members_is_ignored(Config) ->
    RaSystem = helpers:get_ra_system_name(Config),
    StoreId = RaSystem,

    ct:pal("Start with empty initial_members"),
    ?assertEqual(
       {ok, StoreId},
       khepri:start(RaSystem, #{cluster_name => StoreId,
                                initial_members => []})),

    ?assertEqual(
       ok,
       khepri_cluster:wait_for_leader(StoreId)),

    ct:pal("Verify that the store is working and unclustered"),
    ThisMember = khepri_cluster:this_member(StoreId),
    ?assertEqual(
       {ok, [ThisMember]},
       khepri_cluster:members(StoreId)),

    ok.

non_existent_initial_members_is_an_error(Config) ->
    RaSystem = helpers:get_ra_system_name(Config),
    StoreId = RaSystem,

    ct:pal("Start with non-existent initial_members"),
    ThisMember = khepri_cluster:this_member(StoreId),
    NonExistentMember1 = khepri_cluster:node_to_member(
                           StoreId, nonexistent_1@localhost),
    NonExistentMember2 = khepri_cluster:node_to_member(
                           StoreId, nonexistent_2@localhost),
    ?assertEqual(
       {error, cluster_not_formed},
       khepri:start(
         RaSystem, #{cluster_name => StoreId,
                     initial_members => [ThisMember,
                                         NonExistentMember1,
                                         NonExistentMember2]})),

    ok.

fail_to_join_if_not_started(Config) ->
    PropsPerNode = ?config(ra_system_props, Config),
    [Node1, Node2, _Node3] = maps:keys(PropsPerNode),

    %% We assume all nodes are using the same Ra system name & store ID.
    RaSystem = helpers:get_ra_system_name(Config),
    StoreId = RaSystem,

    ct:pal("Cluster node"),
    ?assertEqual(
       {error, ?khepri_error(
                  not_a_khepri_store,
                  #{store_id => StoreId})},
       helpers:call(Config,
         Node1, khepri_cluster, join, [StoreId, Node2])),

    ok.

fail_to_join_non_existing_node(Config) ->
    RaSystem = helpers:get_ra_system_name(Config),
    StoreId = RaSystem,

    ct:pal("Start database"),
    ?assertEqual(
       {ok, StoreId},
       khepri:start(RaSystem, StoreId)),

    ct:pal("Cluster node"),
    RemoteNode = non_existing@localhost,
    ?assertEqual(
       {error, ?khepri_error(
                  failed_to_join_remote_khepri_node,
                  #{store_id => StoreId,
                    node => RemoteNode})},
       khepri_cluster:join(StoreId, RemoteNode)),

    ThisMember = khepri_cluster:this_member(StoreId),
    ?assertEqual(
       {ok, [ThisMember]},
       khepri_cluster:members(StoreId)),

    ct:pal("Stop database"),
    ?assertEqual(
       ok,
       khepri:stop(StoreId)),

    ok.

fail_to_join_non_existing_store(Config) ->
    PropsPerNode = ?config(ra_system_props, Config),
    [Node1, Node2, _Node3] = maps:keys(PropsPerNode),

    %% We assume all nodes are using the same Ra system name & store ID.
    RaSystem = helpers:get_ra_system_name(Config),
    StoreId = RaSystem,

    ct:pal("Start database"),
    ?assertEqual(
       {ok, StoreId},
       helpers:call(Config, Node1, khepri, start, [RaSystem, StoreId])),

    ct:pal("Cluster node"),
    ?assertEqual(
       {error, noproc},
       helpers:call(Config,
         Node1, khepri_cluster, join, [StoreId, Node2])),

    ?assertEqual(
       {ok, [khepri_cluster:node_to_member(StoreId, Node1)]},
       helpers:call(Config,
         Node1, khepri_cluster, members, [StoreId])),

    ct:pal("Stop database"),
    ?assertEqual(
       ok,
       helpers:call(Config, Node1, khepri, stop, [StoreId])),

    ok.

can_use_default_store_on_single_node(_Config) ->
    Node = node(),
    ?assertMatch({ok, _}, application:ensure_all_started(khepri)),
    DataDir = khepri_cluster:get_default_ra_system_or_data_dir(),
    ?assertNot(filelib:is_dir(DataDir)),

    ?assertEqual({error, noproc}, khepri:is_empty()),

    ?assertEqual({error, noproc}, khepri:get([foo])),
    ?assertEqual({error, noproc}, khepri:exists([foo])),
    ?assertEqual({error, noproc}, khepri:has_data([foo])),
    ?assertEqual({error, noproc}, khepri:is_sproc([foo])),

    ?assertEqual({error, noproc}, khepri_cluster:members()),
    ?assertEqual(
       {error, noproc},
       khepri_cluster:members(#{favor => low_latency})),
    ?assertEqual({error, noproc}, khepri_cluster:nodes()),
    ?assertEqual(
       {error, noproc},
       khepri_cluster:nodes(#{favor => low_latency})),

    ?assertEqual({error, noproc}, khepri_cluster:wait_for_leader()),

    {ok, StoreId} = khepri:start(),
    ?assert(filelib:is_dir(DataDir)),

    ?assertEqual(true, khepri:is_empty()),

    ?assertEqual(ok, khepri:create([foo], value1)),
    ?assertEqual(ok, khepri:put([foo], value2)),
    ?assertEqual(ok, khepri:put_many([foo], value2)),
    ?assertEqual(ok, khepri:update([foo], value3)),
    ?assertEqual(ok, khepri:compare_and_swap([foo], value3, value4)),

    ?assertEqual(false, khepri:is_empty(#{})),

    ?assertMatch(
       {error, ?khepri_error(mismatching_node, _)},
        khepri_adv:create([foo], value1)),
    ?assertEqual(
       {ok, #{[foo] => #{data => value4,
                         payload_version => 5}}},
       khepri_adv:put([foo], value2)),
    ?assertEqual(
       {ok, #{[foo] => #{data => value2,
                         payload_version => 5}}},
       khepri_adv:put_many([foo], value2)),
    ?assertEqual(
       {ok, #{[foo] => #{data => value2,
                         payload_version => 6}}},
       khepri_adv:update([foo], value3)),
    ?assertEqual(
       {ok, #{[foo] => #{data => value3,
                         payload_version => 7}}},
       khepri_adv:compare_and_swap([foo], value3, value4)),

    ?assertEqual(true, khepri:exists([foo])),
    ?assertEqual({ok, value4}, khepri:get([foo])),
    ?assertEqual({ok, value4}, khepri:get([foo], #{})),
    ?assertEqual({ok, value4}, khepri:get_or([foo], default)),
    ?assertEqual({ok, value4}, khepri:get_or([foo], default, #{})),
    ?assertEqual({ok, #{[foo] => value4}}, khepri:get_many([foo])),
    ?assertEqual({ok, #{[foo] => value4}}, khepri:get_many([foo], #{})),
    ?assertEqual({ok, #{[foo] => value4}}, khepri:get_many_or([foo], default)),
    ?assertEqual(
       {ok, #{[foo] => value4}},
       khepri:get_many_or([foo], default, #{})),

    ?assertEqual(
       {ok, #{[foo] => ok}},
       khepri:fold([foo], fun(P, _NP, Acc) -> Acc#{P => ok} end, #{})),
    ?assertEqual(
       {ok, #{[foo] => ok}},
       khepri:fold([foo], fun(P, _NP, Acc) -> Acc#{P => ok} end, #{}, #{})),

    ?assertEqual(
       ok,
       khepri:foreach([foo], fun(_P, _NP) -> ok end)),
    ?assertEqual(
       ok,
       khepri:foreach([foo], fun(_P, _NP) -> ok end, #{})),

    ?assertEqual(
       {ok, #{[foo] => ok}},
       khepri:map([foo], fun(_P, _NP) -> ok end)),
    ?assertEqual(
       {ok, #{[foo] => ok}},
       khepri:map([foo], fun(_P, _NP) -> ok end, #{})),

    ?assertEqual(
       {ok, #{[foo] => value4}},
       khepri:filter([foo], fun(_P, _NP) -> true end)),
    ?assertEqual(
       {ok, #{[foo] => value4}},
       khepri:filter([foo], fun(_P, _NP) -> true end, #{})),

    ?assertEqual(
       {ok, #{[foo] => #{data => value4,
                         payload_version => 7}}},
       khepri_adv:get([foo])),
    ?assertEqual(
       {ok, #{[foo] => #{data => value4,
                         payload_version => 7}}},
       khepri_adv:get([foo], #{})),
    ?assertEqual(
       {ok, #{[foo] => #{data => value4,
                         payload_version => 7}}},
       khepri_adv:get_many([foo])),
    ?assertEqual(
       {ok, #{[foo] => #{data => value4,
                         payload_version => 7}}},
       khepri_adv:get_many([foo], #{})),

    %% We make a fake computation to "generate" the behaviour name. This is to
    %% circumvent Dialyzer who will detect if we pass an unknown behaviour atom
    %% here. `khepri_machine:does_api_comply_with/2' accepts any atom but the
    %% spec indicates in only supports a specific list to help use detect
    %% misuses.
    UnknownBehaviour = list_to_atom("some_behaviour"),
    ?assertNot(khepri_machine:does_api_comply_with(UnknownBehaviour, StoreId)),

    ?assertEqual({ok, [{StoreId, Node}]}, khepri_cluster:members()),
    ?assertEqual(
       {ok, [{StoreId, Node}]},
       khepri_cluster:members(#{favor => low_latency})),
    ?assertEqual({ok, [Node]}, khepri_cluster:nodes()),
    ?assertEqual({ok, [Node]}, khepri_cluster:nodes(#{favor => low_latency})),

    ?assertEqual(ok, khepri_cluster:wait_for_leader()),

    ?assertEqual(ok, khepri:stop()),
    ?assertEqual({error, noproc}, khepri:get([foo])),
    ?assertEqual({error, noproc}, khepri:exists([foo])),
    ?assertEqual({error, noproc}, khepri:has_data([foo])),
    ?assertEqual({error, noproc}, khepri:is_sproc([foo])),

    ?assertEqual({ok, StoreId}, khepri:start()),
    ?assertEqual({ok, value4}, khepri:get([foo])),
    ?assertEqual(true, khepri:has_data([foo])),
    ?assertEqual(false, khepri:is_sproc([foo])),
    ?assertThrow(
       ?khepri_exception(
          denied_execution_of_non_sproc_node,
          #{path := [foo],
            args := [],
            node_props := #{data := value4,
                            payload_version := 7}}),
       khepri:run_sproc([foo], [])),
    ?assertEqual({ok, 1}, khepri:count("**")),
    ?assertEqual(
       ok,
       khepri:register_trigger(
         trigger_id,
         [foo],
         [sproc])),
    ?assertEqual(
       ok,
       khepri:register_trigger(
         trigger_id,
         [foo],
         [sproc], #{})),

    ProjectionName1 = projection1,
    ?assertEqual(false, khepri:has_projection(ProjectionName1)),
    ?assertEqual(
       false,
       khepri:has_projection(ProjectionName1, #{favor => consistency})),
    Projection1 = khepri_projection:new(
                    ProjectionName1,
                    fun(Path, Data) -> {Path, Data} end),
    ?assertEqual(ok, khepri:register_projection("/**", Projection1)),
    ?assertEqual(
       {error, ?khepri_error(
                 projection_already_exists,
                 #{name => ProjectionName1})},
       khepri:register_projection("/**", Projection1)),
    ?assertEqual(
       true,
       khepri:has_projection(ProjectionName1, #{favor => consistency})),

    ProjectionName2 = projection2,
    ?assertEqual(false, khepri:has_projection(ProjectionName2)),
    Projection2 = khepri_projection:new(
                    ProjectionName2,
                    fun(Path, Data) -> {Data, Path} end,
                    #{read_concurrency => true, keypos => 2}),
    ?assertEqual(ok, khepri:register_projection("/**", Projection2, #{})),
    ?assertEqual(true, khepri:has_projection(ProjectionName2)),

    ?assertEqual(ok, khepri:unregister_projections([ProjectionName1])),
    ?assertEqual(
       {ok, #{}},
       khepri_adv:unregister_projections([ProjectionName1])),
    ?assertEqual(ok, khepri:unregister_projections([ProjectionName2], #{})),
    ?assertEqual(
       {ok, #{}},
       khepri_adv:unregister_projections([ProjectionName2], #{})),

    ?assertEqual(ok, khepri:transaction(fun() -> ok end)),
    ?assertEqual(ok, khepri:transaction(fun() -> ok end, ro)),
    ?assertEqual(ok, khepri:transaction(fun() -> ok end, ro, #{})),

    ?assertEqual(ok, khepri:create([bar], value1)),
    ?assertEqual(ok, khepri:clear_payload([bar])),
    ?assertEqual(ok, khepri:clear_many_payloads([bar])),
    ?assertEqual(ok, khepri:delete([bar])),
    ?assertEqual(ok, khepri:delete([bar], #{})),
    ?assertEqual(ok, khepri:delete_many([bar])),
    ?assertEqual(ok, khepri:delete_many([bar], #{})),

    ?assertEqual(ok, khepri:create([bar], value1)),
    ?assertEqual(
       {ok, #{[bar] => #{data => value1,
                         payload_version => 2}}},
       khepri_adv:clear_payload([bar])),
    ?assertEqual(
       {ok, #{[bar] => #{payload_version => 2}}},
       khepri_adv:clear_many_payloads([bar])),
    ?assertEqual(
       {ok, #{[bar] => #{payload_version => 2,
                         delete_reason => explicit}}},
       khepri_adv:delete([bar])),
    ?assertMatch(
       {ok, #{}},
       khepri_adv:delete([bar], #{})),
    ?assertEqual(
       {ok, #{}},
       khepri_adv:delete_many([bar])),
    ?assertEqual(
       {ok, #{}},
       khepri_adv:delete_many([bar], #{})),

    ?assertEqual({ok, StoreId}, khepri:start()),
    ?assertEqual(ok, khepri:reset()),
    ?assertEqual({error, noproc}, khepri:get([foo])),

    ?assertEqual({ok, StoreId}, khepri:start()),
    ?assertMatch(
       {error, ?khepri_error(node_not_found, _)},
       khepri:get([foo])),

    ?assertEqual(ok, khepri:stop()),
    ?assertEqual(ok, application:stop(khepri)),
    ?assertEqual(ok, application:stop(ra)),

    helpers:remove_store_dir(DataDir),
    ?assertNot(filelib:is_dir(DataDir)).

can_start_store_in_specified_data_dir_on_single_node(_Config) ->
    DataDir = atom_to_list(?FUNCTION_NAME),
    ?assertNot(filelib:is_dir(DataDir)),

    ?assertEqual({error, noproc}, khepri:get([foo])),

    {ok, StoreId} = khepri:start(DataDir),
    ?assert(filelib:is_dir(DataDir)),

    ?assertEqual(ok, khepri:create(StoreId, [foo], value1, #{})),
    ?assertEqual(ok, khepri:put(StoreId, [foo], value2, #{})),
    ?assertEqual(ok, khepri:update(StoreId, [foo], value3, #{})),
    ?assertEqual(
       ok,
       khepri:compare_and_swap(StoreId, [foo], value3, value4, #{})),

    ?assertEqual(true, khepri:exists([foo], #{})),
    ?assertEqual({ok, value4}, khepri:get([foo], #{})),

    ?assertEqual(ok, khepri:stop()),
    ?assertEqual({error, noproc}, khepri:get([foo])),

    ?assertEqual({ok, StoreId}, khepri:start(list_to_binary(DataDir))),
    ?assertEqual({ok, value4}, khepri:get([foo])),
    ?assertEqual({ok, value4}, khepri:get_or([foo], no_data)),
    ?assertEqual(true, khepri:has_data([foo], #{})),
    ?assertEqual(false, khepri:is_sproc([foo], #{})),
    ?assertThrow(
       ?khepri_exception(
          denied_execution_of_non_sproc_node,
          #{path := [foo],
            args := [],
            node_props := #{data := value4,
                            payload_version := 4}}),
       khepri:run_sproc([foo], [], #{})),
    ?assertEqual({ok, 1}, khepri:count("**", #{})),

    ?assertEqual(ok, khepri:create([bar], value1)),
    ?assertEqual(ok, khepri:clear_payload([bar])),
    ?assertEqual(ok, khepri:delete([bar], #{})),

    ?assertEqual({ok, StoreId}, khepri:start(DataDir)),
    ?assertEqual(ok, khepri:reset(10000)),
    ?assertEqual({error, noproc}, khepri:get([foo])),

    ?assertEqual({ok, StoreId}, khepri:start(DataDir)),
    ?assertMatch(
       {error, ?khepri_error(node_not_found, _)},
       khepri:get([foo])),

    ?assertEqual({ok, StoreId}, khepri:start(DataDir)),
    ?assertEqual(ok, khepri:reset(StoreId, 10000)),
    ?assertEqual({error, noproc}, khepri:get([foo])),

    ?assertEqual(ok, khepri:stop()),
    ?assertEqual(ok, application:stop(khepri)),
    ?assertEqual(ok, application:stop(ra)),

    helpers:remove_store_dir(DataDir),
    ?assertNot(filelib:is_dir(DataDir)).

requesting_snapshot_on_old_machine_does_not_crash(Config) ->
    Node = node(),
    RaSystem = helpers:get_ra_system_name(Config),
    StoreId = RaSystem,

    meck:new(khepri_machine, [passthrough]),
    meck:expect(khepri_machine, version, fun() -> 0 end),
    meck:validate(khepri_machine),

    try
        ct:pal("Start database"),
        RaServerConfig = #{cluster_name => StoreId,
                           machine_config => #{snapshot_interval => 4}},
        ?assertEqual(
           {ok, StoreId},
           khepri:start(RaSystem, RaServerConfig)),

        Reason = io_lib:format(
                   "from test ~s:~s:~b", [?MODULE, ?FUNCTION_NAME, ?LINE]),
        ok = helpers:call(
               Config, Node,
               khepri_machine, request_snapshot, [StoreId, Reason, #{}]),

        ct:pal("Stop database"),
        ?assertEqual(
           ok,
           khepri:stop(StoreId))
    after
        meck:unload(khepri_machine)
    end,
    ok.

can_set_snapshot_interval(Config) ->
    Node = node(),
    RaSystem = helpers:get_ra_system_name(Config),
    StoreId = RaSystem,

    meck:new(khepri_machine, [passthrough]),
    meck:expect(khepri_machine, version, fun() -> 3 end),
    meck:validate(khepri_machine),

    try
        ct:pal("Start database"),
        RaServerConfig = #{cluster_name => StoreId,
                           machine_config => #{snapshot_interval => 4}},
        ?assertEqual(
           {ok, StoreId},
           khepri:start(RaSystem, RaServerConfig)),

        RaServer = khepri_cluster:node_to_member(StoreId, Node),
        ?assertMatch(
           {ok, #{log := #{snapshot_index := undefined}}, RaServer},
           ra:member_overview(RaServer)),

        ?assertEqual(ok, khepri:fence(StoreId)),

        ct:pal("Verify applied command count is 1 (`machine_version` command)"),
        ?assertMatch(
           #{applied_command_count := 1},
           khepri_machine:process_query(
             StoreId,
             fun khepri_machine:get_metrics/1,
             #{})),

        ct:pal("Submit command 2 (`put`)"),
        ?assertEqual(ok, khepri:put(StoreId, [foo], value1)),

        ct:pal("Verify applied command count is 2"),
        ?assertMatch(
           #{applied_command_count := 2},
           khepri_machine:process_query(
             StoreId,
             fun khepri_machine:get_metrics/1,
             #{})),

        ct:pal("Submit command 3 (`put`)"),
        ?assertEqual(ok, khepri:put(StoreId, [foo], value1)),

        ct:pal("Verify applied command count is 3"),
        ?assertMatch(
           #{applied_command_count := 3},
           khepri_machine:process_query(
             StoreId,
             fun khepri_machine:get_metrics/1,
             #{})),

        ?assertMatch(
           {ok, #{log := #{snapshot_index := undefined}}, RaServer},
           ra:member_overview(RaServer)),

        ct:pal("Submit command 4 (`put`)"),
        ?assertEqual(ok, khepri:put(StoreId, [foo], value1)),

        await_snapshot_index(RaServer, 4),

        ct:pal("Verify applied command count is reset"),
        ?assertMatch(
           Metrics
             when not is_map_key(applied_command_count, Metrics) andalso
                  not is_map_key(unreleased_command_footprint, Metrics),
           khepri_machine:process_query(
             StoreId,
             fun khepri_machine:get_metrics/1,
             #{})),

        ct:pal("Stop database"),
        ?assertEqual(
           ok,
           khepri:stop(StoreId))
    after
        meck:unload(khepri_machine)
    end,
    ok.

can_use_snapshot_strategy_from_macver4(Config) ->
    Node = node(),
    RaSystem = helpers:get_ra_system_name(Config),
    StoreId = RaSystem,

    meck:new(khepri_machine, [passthrough]),
    meck:expect(khepri_machine, version, fun() -> 4 end),
    meck:validate(khepri_machine),

    try
        ct:pal("Start database"),
        Threshold = 100,
        TimeInterval = 2,
        RaServerConfig = #{cluster_name => StoreId,
                           machine_config =>
                           #{unreleased_command_footprint_threshold => Threshold,
                             snapshot_time_interval => TimeInterval}},
        ?assertEqual(
           {ok, StoreId},
           khepri:start(RaSystem, RaServerConfig)),

        RaServer = khepri_cluster:node_to_member(StoreId, Node),
        {ok, Overview1, RaServer} = ra:member_overview(RaServer),
        ?assertMatch(#{log := #{snapshot_index := undefined}}, Overview1),
        #{aux := AuxState1} = Overview1,
        ?assert(khepri_machine_aux_v0:is_state(AuxState1)),

        ?assertEqual(ok, khepri:fence(StoreId)),

        ct:pal("Submit large command"),
        Value = string:pad("", Threshold, trailing, $1),
        ?assertEqual(ok, khepri:put(StoreId, [foo], Value)),

        ct:pal("Verify unreleased command footprint is above threshold"),
        ?assertMatch(
           #{unreleased_command_footprint := Footprint2}
             when Footprint2 >= Threshold,
           khepri_machine:process_query(
             StoreId,
             fun khepri_machine:get_metrics/1,
             #{})),

        ct:pal("Still no snapshot taken"),
        {ok, Overview2, RaServer} = ra:member_overview(RaServer),
        ?assertMatch(#{log := #{snapshot_index := undefined}}, Overview2),
        #{aux := AuxState2} = Overview2,
        ?assert(khepri_machine_aux_v0:is_state(AuxState2)),

        ct:pal("Wait that the time interval has elapsed"),
        timer:sleep(TimeInterval * 1000 + 200),

        ct:pal("Submit command after snapshot time interval elapsed"),
        ?assertEqual(ok, khepri:put(StoreId, [foo], value)),

        await_snapshot_index(RaServer, 3),

        ct:pal("Verify metrics are reset"),
        ?assertMatch(
           Metrics
             when not is_map_key(applied_command_count, Metrics) andalso
                  not is_map_key(unreleased_command_footprint, Metrics),
           khepri_machine:process_query(
             StoreId,
             fun khepri_machine:get_metrics/1,
             #{})),

        ct:pal("Stop database"),
        ?assertEqual(
           ok,
           khepri:stop(StoreId))
    after
        meck:unload(khepri_machine)
    end,
    ok.

can_use_snapshot_strategy_from_macver5(Config) ->
    Node = node(),
    RaSystem = helpers:get_ra_system_name(Config),
    StoreId = RaSystem,

    meck:new(khepri_machine, [passthrough]),
    meck:expect(khepri_machine, version, fun() -> 5 end),
    meck:validate(khepri_machine),

    try
        ct:pal("Start database"),
        Threshold = 100,
        TimeInterval = 4,
        RaServerConfig = #{cluster_name => StoreId,
                           machine_config =>
                           #{unreleased_command_footprint_threshold => Threshold,
                             snapshot_time_interval => TimeInterval}},
        ?assertEqual(
           {ok, StoreId},
           khepri:start(RaSystem, RaServerConfig)),

        ?assertEqual(ok, khepri:fence(StoreId)),
        ?assertEqual(
           ok,
           khepri_cluster:wait_for_effective_behaviour(
             StoreId, snapshot_from_aux_handler)),

        ct:pal("Force a snapshot to start the test on a known basis"),
        ?assertEqual(ok, khepri:put(StoreId, [foo], initial)),
        ?assertEqual(
           ok,
           khepri_machine:request_snapshot(
             StoreId, "for testing purpose", #{})),

        RaServer = khepri_cluster:node_to_member(StoreId, Node),
        await_snapshot_index(RaServer, 1),
        {ok, Overview1, RaServer} = ra:member_overview(RaServer),
        #{log := #{snapshot_index := InitialSnapshotIndex}} = Overview1,
        ?assertNotEqual(undefined, InitialSnapshotIndex),
        #{aux := AuxState1} = Overview1,
        ?assertNot(khepri_machine_aux_v0:is_state(AuxState1)),
        ?assert(khepri_machine_aux:is_state(AuxState1)),

        ct:pal("Submit large command"),
        Value = string:pad("", Threshold, trailing, $1),
        ?assertEqual(ok, khepri:put(StoreId, [foo], Value)),

        ct:pal("Verify unreleased command footprint is above threshold"),
        {ok, Overview2, RaServer} = ra:member_overview(RaServer),
        #{aux := AuxState2} = Overview2,
        ?assertMatch(
           Footprint2 when Footprint2 >= Threshold,
           khepri_machine_aux:get_unreleased_command_footprint(AuxState2)),
        ?assertMatch(
           Metrics1
             when not is_map_key(applied_command_count, Metrics1) andalso
                  not is_map_key(unreleased_command_footprint, Metrics1) andalso
                  not is_map_key(last_snapshot_request_timestamp, Metrics1),
           khepri_machine:process_query(
             StoreId,
             fun khepri_machine:get_metrics/1,
             #{})),

        ct:pal("Still no snapshot taken"),
        #{log := #{snapshot_index := SnapshotIndex2}} = Overview2,
        ?assertEqual(InitialSnapshotIndex, SnapshotIndex2),
        ?assertNot(khepri_machine_aux_v0:is_state(AuxState2)),
        ?assert(khepri_machine_aux:is_state(AuxState2)),

        ct:pal("Wait that the time interval has elapsed"),
        TSBeforeSnapshot = khepri_machine:take_snaspshot_timestamp(),
        timer:sleep(TimeInterval * 1000 + 200),

        ct:pal("Submit command after snapshot time interval elapsed"),
        ?assertEqual(ok, khepri:put(StoreId, [foo], value)),

        await_snapshot_index(RaServer, InitialSnapshotIndex + 1),
        TSAfterSnapshot = khepri_machine:take_snaspshot_timestamp(),

        ct:pal(
          "Verify snapshot state in aux state was updated after snapshot "
          "request"),
        {ok, Overview3, RaServer} = ra:member_overview(RaServer),
        #{aux := AuxState3} = Overview3,
        ?assertEqual(
           0,
           khepri_machine_aux:get_unreleased_command_footprint(AuxState3)),
        ?assertMatch(
           TS when TS > TSBeforeSnapshot andalso TS =< TSAfterSnapshot,
           khepri_machine_aux:get_last_snapshot_request_timestamp(AuxState3)),

        ct:pal("Verify state machine metrics are never set"),
        ?assertMatch(
           Metrics2
             when not is_map_key(applied_command_count, Metrics2) andalso
                  not is_map_key(unreleased_command_footprint, Metrics2) andalso
                  not is_map_key(last_snapshot_request_timestamp, Metrics2),
           khepri_machine:process_query(
             StoreId,
             fun khepri_machine:get_metrics/1,
             #{})),

        ct:pal("Stop database"),
        ?assertEqual(
           ok,
           khepri:stop(StoreId))
    after
        meck:unload(khepri_machine)
    end,
    ok.

await_snapshot_index(RaServer, ExpectedIndex) ->
    await_snapshot_index(RaServer, ExpectedIndex, 50).

await_snapshot_index(RaServer, ExpectedIndex, Retries) ->
    {ok, #{log := #{snapshot_index := ActualIndex}}, RaServer} =
      ra:member_overview(RaServer),
    case is_integer(ActualIndex) andalso ActualIndex >= ExpectedIndex of
        true ->
            ok;
        false ->
            case Retries of
                0 ->
                    erlang:error({await_snapshot_index,
                                  [{expected, ExpectedIndex},
                                   {value, ActualIndex}]});
                _ ->
                    timer:sleep(10),
                    await_snapshot_index(RaServer, ExpectedIndex, Retries - 1)
            end
    end.

can_repair_invalid_snapshot_timestamp(Config) ->
    Node = node(),
    RaSystem = helpers:get_ra_system_name(Config),
    StoreId = RaSystem,
    RaServer = khepri_cluster:node_to_member(StoreId, Node),

    Threshold = 100,
    TimeInterval = 2,
    Value = string:pad("", Threshold, trailing, $1),

    %% Simulate that the last snapshot has a timestamp in the future. Before
    %% the bug fix, this happened when the state machine was restarted because
    %% the timestamp was based on the monotonic clock which is kind of the
    %% Erlang VM uptime.
    meck:new(khepri_machine, [passthrough, no_link]),
    meck:expect(khepri_machine, version, fun() -> 4 end),
    meck:expect(
      khepri_machine, init,
      fun(InitArgs) ->
              State = meck:passthrough([InitArgs]),
              Metrics = khepri_machine:get_metrics(State),

              Now = erlang:monotonic_time(second),
              Future = Now + 10_000_000,
              Metrics1 = Metrics#{last_snapshot_request_timestamp => Future},
              logger:debug(
                "For the ~s testcase:~n"
                "- Set snapshot timestamp in the future: ~b -> ~b",
                [?FUNCTION_NAME, Now, Future]),
              State1 = khepri_machine:set_metrics(State, Metrics1),
              State1
      end),

    %% Disable the workaround by overloading the check function. This ensures
    %% that without it and with the invalid timestamp recorded above, snapshots
    %% are not requested when they should be.
    meck:expect(
      khepri_machine, needs_snapshot_to_fix_timestamp,
      fun(_State) -> false end),

    try
        ct:pal("Start database"),
        RaServerConfig = #{cluster_name => StoreId,
                           machine_config =>
                           #{unreleased_command_footprint_threshold => Threshold,
                             snapshot_time_interval => TimeInterval}},
        ?assertEqual(
           {ok, StoreId},
           khepri:start(RaSystem, RaServerConfig)),
        ?assertEqual(
           ok,
           khepri_cluster:wait_for_effective_behaviour(StoreId, request_snapshot)),

        ct:pal("Verify the timestamp is problematic"),
        Now1 = erlang:monotonic_time(second),
        ?assertMatch(
           Metrics
             when is_map_key(last_snapshot_request_timestamp, Metrics) andalso
                  map_get(last_snapshot_request_timestamp, Metrics) > Now1,
                  khepri_machine:process_query(
                    StoreId,
                    fun khepri_machine:get_metrics/1,
                    #{})),

        ct:pal("Submit large command"),
        ?assertEqual(ok, khepri:put(StoreId, [foo], Value)),

        {ok, #{log := Log1}, RaServer} = ra:member_overview(RaServer),
        #{last_index := Index1} = Log1,

        ct:pal(
          "Verify conditions for a snapshot are in a bad state with "
          "the workaround disabled"),
        State1 = khepri_machine:process_query(
                   StoreId,
                   fun(State) -> State end,
                   #{}),
        ?assertNot(
           khepri_machine:should_request_snapshot_from_machine(State1)),
        ?assertNot(
           khepri_machine:needs_snapshot_after_some_time(State1)),
        ?assertMatch(
           {true, _},
           khepri_machine:request_snapshot_based_on_unreleased_command_footprint(
             State1)),

        ct:pal(
          "Wait for a snapshot that will never be taken; this times out"),
        ?assertError(
           {await_snapshot_index, [{expected, Index1}, {value, undefined}]},
           await_snapshot_index(RaServer, Index1)),

        meck:delete(khepri_machine, init, 1),
        meck:delete(khepri_machine, needs_snapshot_to_fix_timestamp, 1),

        ct:pal("Submit large command"),
        ?assertEqual(ok, khepri:put(StoreId, [bar], Value)),

        ct:pal("Wait for a snapshot; it is effectively taken"),
        {ok, #{log := Log2}, RaServer} = ra:member_overview(RaServer),
        #{last_index := Index2} = Log2,

        await_snapshot_index(RaServer, Index2),

        ct:pal("Verify the timestamp is correct"),
        Now2 = erlang:monotonic_time(second),
        ?assertMatch(
           Metrics
             when is_map_key(last_snapshot_request_timestamp, Metrics) andalso
                  map_get(last_snapshot_request_timestamp, Metrics) =< Now2,
                  khepri_machine:process_query(
                    StoreId,
                    fun khepri_machine:get_metrics/1,
                    #{})),

        ct:pal("Stop database"),
        ?assertEqual(
           ok,
           khepri:stop(StoreId))
    after
        ct:pal("Revert `khepri_machine' overloaded functions"),
        meck:unload(khepri_machine)
    end,
    ok.

can_repair_invalid_snapshot_timestamp_from_leader(Config) ->
    can_repair_invalid_snapshot_timestamp_from_member(Config, leader).

can_repair_invalid_snapshot_timestamp_from_follower(Config) ->
    can_repair_invalid_snapshot_timestamp_from_member(Config, follower).

can_repair_invalid_snapshot_timestamp_from_member(Config, RaState) ->
    PropsPerNode = ?config(ra_system_props, Config),
    [Node1, Node2, Node3] = Nodes = maps:keys(PropsPerNode),

    %% We assume all nodes are using the same Ra system name & store ID.
    RaSystem = helpers:get_ra_system_name(Config),
    StoreId = RaSystem,

    Threshold = 100,
    TimeInterval = 2,
    Value = string:pad("", Threshold, trailing, $1),

    %% Simulate that the last snapshot has a timestamp in the future. Before
    %% the bug fix, this happened when the state machine was restarted because
    %% the timestamp was based on the monotonic clock which is kind of the
    %% Erlang VM uptime.
    lists:foreach(
      fun(Node) ->
              _ = helpers:call(
                    Config, Node,
                    meck, new, [khepri_machine, [passthrough, no_link]]),
              _ = helpers:call(
                    Config, Node,
                    meck, expect, [khepri_machine, version, fun() -> 4 end]),
              _ = helpers:call(
                    Config, Node,
                    meck, expect,
                    [khepri_machine, init,
                     fun(InitArgs) ->
                             State = meck:passthrough([InitArgs]),
                             Metrics = khepri_machine:get_metrics(State),

                             Now = erlang:monotonic_time(second),
                             Future = Now + 100_000_000,
                             Metrics1 = Metrics#{last_snapshot_request_timestamp => Future},
                             logger:debug(
                               "For the ~s testcase:~n"
                               "- Set snapshot timestamp in the future on node ~s: ~b -> ~b",
                               [?FUNCTION_NAME, Node, Now, Future]),
                             State1 = khepri_machine:set_metrics(State, Metrics1),
                             State1
                     end]),

              %% Disable the workaround by overloading the check function. This ensures
              %% that without it and with the invalid timestamp recorded above, snapshots
              %% are not requested when they should be.
              _ = helpers:call(
                    Config, Node,
                    meck, expect,
                    [khepri_machine, needs_snapshot_to_fix_timestamp,
                     fun(_State) -> false end])
      end, Nodes),

    ct:pal("Start database"),
    RaServerConfig = #{cluster_name => StoreId,
                       machine_config =>
                       #{unreleased_command_footprint_threshold => Threshold,
                         snapshot_time_interval => TimeInterval}},

    ct:pal("Start database + cluster nodes"),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri:start() from node ~s", [Node]),
              ?assertEqual(
                 {ok, StoreId},
                 helpers:call(
                   Config, Node, khepri, start, [RaSystem, RaServerConfig]))
      end, Nodes),
    %% This (gratuitous) restart of Khepri stores is to ensure the remembered
    %% `RaServerConfig' contains everything we need in `join()' later. Indeed,
    %% `join()' calls `do_start_server()' which assumes the presence of some
    %% keys in `RaServerConfig'.
    lists:foreach(
      fun(Node) ->
              ct:pal("- Restart Khepri store on node ~s", [Node]),
              ?assertEqual(
                 ok,
                 helpers:call(Config, Node, khepri, stop, [StoreId])),
              ?assertEqual(
                 {ok, StoreId},
                 helpers:call(
                   Config, Node, khepri, start, [RaSystem, RaServerConfig]))
      end, Nodes),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri_cluster:join() from node ~s", [Node]),
              ?assertEqual(
                 ok,
                 helpers:call(
                   Config, Node, khepri_cluster, join, [StoreId, Node3]))
      end, [Node1, Node2]),

    LeaderId = helpers:get_leader_in_store(Config, StoreId, Nodes),
    {StoreId, LeaderNode} = LeaderId,
    {TestedNode,
     TestedServer} = case RaState of
                         leader ->
                             {LeaderNode, LeaderId};
                         follower ->
                             [FollowerNode | _] = Nodes -- [LeaderNode],
                             FollowerId = khepri_cluster:node_to_member(
                                            StoreId, FollowerNode),
                             {FollowerNode, FollowerId}
                     end,
    ct:pal("Leader node = ~p~nTested node = ~p", [LeaderNode, TestedNode]),

    ?assertEqual(
       {ok, Nodes},
       helpers:call(
         Config, TestedNode,
         khepri_cluster, nodes, [StoreId])),

    ?assertEqual(
       ok,
       helpers:call(
         Config, TestedNode,
         khepri_cluster, wait_for_effective_behaviour,
         [StoreId, request_snapshot])),

    ct:pal("Verify the timestamp is problematic"),
    Now1 = erlang:monotonic_time(second),
    ?assertMatch(
       Metrics
         when is_map_key(last_snapshot_request_timestamp, Metrics) andalso
              map_get(last_snapshot_request_timestamp, Metrics) > Now1,
              helpers:call(
                Config, TestedNode,
                khepri_machine, process_query,
                [StoreId, fun khepri_machine:get_metrics/1, #{}])),

    ct:pal("Submit large command"),
    ?assertEqual(
       ok,
       helpers:call(
         Config, TestedNode,
         khepri, put, [StoreId, [foo], Value])),

    {ok, #{log := Log1}, _} = ra:member_overview(TestedServer),
    #{last_index := Index1} = Log1,

    ct:pal(
      "Verify conditions for a snapshot are in a bad state with "
      "the workaround disabled"),
    State = helpers:call(
              Config, TestedNode,
              khepri_machine, process_query,
              [StoreId, fun(State) -> State end, #{}]),
    ?assertNot(
       helpers:call(
         Config, TestedNode,
         khepri_machine, should_request_snapshot_from_machine, [State])),
    ?assertEqual(
       false,
       helpers:call(
         Config, TestedNode,
         khepri_machine, needs_snapshot_after_some_time, [State])),
    ?assertMatch(
       {true, _},
       helpers:call(
         Config, TestedNode,
         khepri_machine,
         request_snapshot_based_on_unreleased_command_footprint,
         [State])),

    ct:pal(
      "Wait for a snapshot that will never be taken; this times out"),
    ?assertError(
       {await_snapshot_index, [{expected, Index1}, {value, undefined}]},
       await_snapshot_index(TestedServer, Index1)),

    _ = helpers:call(
          Config, TestedNode,
          meck, delete, [khepri_machine, init, 1]),
    _ = helpers:call(
          Config, TestedNode,
          meck, delete, [khepri_machine, needs_snapshot_to_fix_timestamp, 1]),

    ct:pal("Submit large command"),
    ?assertEqual(
       ok,
       helpers:call(
         Config, TestedNode,
         khepri,put, [StoreId, [bar], Value])),

    ct:pal("Wait for a snapshot; it is effectively taken"),
    {ok, #{log := Log2}, _} = ra:member_overview(TestedServer),
    #{last_index := Index2} = Log2,

    await_snapshot_index(TestedServer, Index2),

    ct:pal("Verify the timestamp is correct"),
    Now2 = erlang:monotonic_time(second),
    ?assertMatch(
       Metrics
         when is_map_key(last_snapshot_request_timestamp, Metrics) andalso
              map_get(last_snapshot_request_timestamp, Metrics) =< Now2,
              helpers:call(
                Config, TestedNode,
                khepri_machine, process_query,
                [StoreId, fun khepri_machine:get_metrics/1, #{}])),

    ct:pal("Stop database"),
    ?assertEqual(
       ok,
       khepri:stop(StoreId)),
    ok.

projections_are_consistent_on_three_node_cluster(Config) ->
    ProjectionName = ?MODULE,

    %% We helpers:call `khepri_projection:new/2' on the local node and thus
    %% need Khepri.
    ?assertMatch({ok, _}, application:ensure_all_started(khepri)),

    PropsPerNode = ?config(ra_system_props, Config),
    [Node1, Node2, Node3] = Nodes = maps:keys(PropsPerNode),

    %% We assume all nodes are using the same Ra system name & store ID.
    RaSystem = helpers:get_ra_system_name(Config),
    StoreId = RaSystem,

    ct:pal("Projection table does not exist before registering"),
    lists:foreach(
      fun(Node) ->
              ct:pal("- ets:info/1 from node ~s", [Node]),
              ?assertEqual(
                 undefined,
                 helpers:call(Config, Node, ets, info, [ProjectionName]))
      end, Nodes),

    ct:pal("Start database + cluster nodes"),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri:start() from node ~s", [Node]),
              ?assertEqual(
                 {ok, StoreId},
                 helpers:call(
                   Config, Node, khepri, start, [RaSystem, StoreId]))
      end, Nodes),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri_cluster:join() from node ~s", [Node]),
              ?assertEqual(
                 ok,
                 helpers:call(
                   Config, Node, khepri_cluster, join, [StoreId, Node3]))
      end, [Node1, Node2]),

    ct:pal("Register projection on node ~s", [Node1]),
    Projection = khepri_projection:new(
                   ProjectionName, fun(Path, Payload) -> {Path, Payload} end),
    helpers:call(Config, Node1,
      khepri, register_projection,
      [StoreId, [?KHEPRI_WILDCARD_STAR_STAR], Projection]),

    ct:pal("The projection table exists on node ~s", [Node1]),
    ?assertNotEqual(
       undefined,
       helpers:call(Config, Node1, ets, info, [ProjectionName])),

    ct:pal("Wait for the projection table to exist on all nodes"),
    %% `khepri:register_projection/4' uses a `reply_mode' of `local' which
    %% blocks until the projection is registered by the cluster member on
    %% `Node1'. The projection is also guaranteed to exist on the leader
    %% member but the remaining cluster members are eventually consistent.
    %% This function polls for the remaining cluster members.
    ok = wait_for_projection_on_nodes(Config, [Node2, Node3], ProjectionName),

    ct:pal("An update by a member looks consistent to that member "
           "when using the `local' `reply_mode'"),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri:put/4 from node ~s", [Node]),
              %% `#{reply_from => local}' makes the `put' immediately
              %% consistent on the caller node.
              ?assertEqual(
                 ok,
                 helpers:call(
                   Config, Node, khepri, put,
                   [StoreId, [foo], value1, #{reply_from => local}])),

              ct:pal("- ets:lookup() from node ~s", [Node]),
              ?assertEqual(
                 [{[foo], value1}],
                 helpers:call(
                   Config, Node, ets, lookup, [ProjectionName, [foo]]))
      end, Nodes),

    LeaderId = helpers:get_leader_in_store(Config, StoreId, Nodes),
    {StoreId, LeaderNode} = LeaderId,
    [FollowerNode | _] = Nodes -- [LeaderNode],

    ct:pal("An update by a follower (~s) is immediately consistent on the "
           "leader (~s) with a `local' `reply_mode'",
           [FollowerNode, LeaderNode]),
    ?assertEqual(
       ok,
       helpers:call(Config, FollowerNode, khepri, put, [StoreId, [foo], value2,
                                            #{reply_from => local}])),
    ?assertEqual(
       [{[foo], value2}],
       helpers:call(Config, LeaderNode, ets, lookup, [ProjectionName, [foo]])),

    ok.

wait_for_projection_on_nodes(_Config, [], _ProjectionName) ->
   ok;
wait_for_projection_on_nodes(Config, [Node | Rest] = Nodes, ProjectionName) ->
   case helpers:call(Config, Node, ets, info, [ProjectionName]) of
      undefined ->
         timer:sleep(10),
         wait_for_projection_on_nodes(Config, Nodes, ProjectionName);
      _Info ->
         ct:pal("- projection ~s exists on node ~s", [ProjectionName, Node]),
         wait_for_projection_on_nodes(Config, Rest, ProjectionName)
   end.

projections_are_updated_when_a_snapshot_is_installed(Config) ->
    %% When a cluster member falls behind on log entries, the leader tries to
    %% catch it up with a snapshot. Specifically: if a cluster member's current
    %% latest raft index is older than the leader's snapshot index, the leader
    %% catches up that member by sending it a snapshot and then any log entries
    %% that follow.
    %%
    %% When this happens the member doesn't see the changes as regular
    %% commands (i.e. handled in `ra_machine:apply/3'). Instead the machine
    %% state is replaced entirely. So when a snapshot is installed we must
    %% restore projections. The machine is alive at this point though so we
    %% can't restore projections the same way as when we restart a member
    %% though. We need to diff the old and new state first to handle any newly
    %% registered or unregistered projections and then to update any existing
    %% projections with updated or deleted records. In `khepri_machine' this is
    %% done in the `snapshot_installed/3' callback implementation.
    %%
    %% To test this we stop a member, apply enough commands to cause the leader
    %% to take a snapshot, and then restart the member and assert that the
    %% projection contents are as expected.

    %% We helpers:call `khepri_projection:new/2' on the local node and thus
    %% need Khepri.
    ?assertMatch({ok, _}, application:ensure_all_started(khepri)),

    PropsPerNode = ?config(ra_system_props, Config),
    [Node1, Node2, Node3] = Nodes = maps:keys(PropsPerNode),

    %% We assume all nodes are using the same Ra system name & store ID.
    RaSystem = helpers:get_ra_system_name(Config),
    StoreId = RaSystem,

    %% Set the snapshot interval low so that we can trigger a snapshot by
    %% sending a few commands.
    RaServerConfig = #{cluster_name => StoreId,
                       machine_config => #{snapshot_interval => 20}},

    ct:pal("Start database + cluster nodes"),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri:start() from node ~s", [Node]),
              ?assertEqual(
                 {ok, StoreId},
                 helpers:call(
                   Config, Node, khepri, start, [RaSystem, RaServerConfig]))
      end, Nodes),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri_cluster:join() from node ~s", [Node]),
              ?assertEqual(
                 ok,
                 helpers:call(
                   Config, Node, khepri_cluster, join, [StoreId, Node3]))
      end, [Node1, Node2]),

    ProjectionName1 = projection_1,
    Projection1 = khepri_projection:new(
                    ProjectionName1,
                    fun(Path, Payload) -> {Path, Payload} end),
    ProjectionName2 = projection_2,
    Projection2 = khepri_projection:new(
                    ProjectionName2,
                    fun(Path, Payload) -> {Path, Payload} end),
    ProjectionName3 = projection_3,
    Projection3 = khepri_projection:new(
                    ProjectionName3,
                    fun(Path, Payload) -> {Path, Payload} end),

    ct:pal("Register projection ~ts on node ~s", [ProjectionName1, Node1]),
    helpers:call(Config, Node1,
      khepri, register_projection,
      [StoreId, [?KHEPRI_WILDCARD_STAR_STAR], Projection1]),
    ok = wait_for_projection_on_nodes(
           Config, [Node2, Node3], ProjectionName1),

    ct:pal("Register projection ~ts on node ~s", [ProjectionName2, Node1]),
    helpers:call(Config, Node1,
      khepri, register_projection,
      [StoreId, [?KHEPRI_WILDCARD_STAR_STAR], Projection2]),
    ok = wait_for_projection_on_nodes(
           Config, [Node2, Node3], ProjectionName2),

    ?assertEqual(
       ok,
       helpers:call(Config, Node3, khepri, put, [StoreId, [key1], value1v1,
                                     #{reply_from => local}])),
    ?assertEqual(
       value1v1,
       helpers:call(
         Config, Node3, ets, lookup_element, [ProjectionName1, [key1], 2])),
    %% This key will be deleted.
    ?assertEqual(
       ok,
       helpers:call(Config, Node3, khepri, put, [StoreId, [key2], value2v1,
                                     #{reply_from => local}])),
    %% So far there isn't a snapshot.
    ?assertMatch(
      {ok, #{log := #{snapshot_index := undefined}}, _},
      ra:member_overview(khepri_cluster:node_to_member(StoreId, Node3))),

    ct:pal(
      "Stop cluster member ~s (quorum is maintained)", [Node1]),
    ok = helpers:call(Config, Node1, khepri, stop, [StoreId]),

    ct:pal("Modify paths which are watched by projections"),
    ct:pal("- set key1:value1v2"),
    ok = helpers:call(Config, Node3, khepri, put, [StoreId, [key1], value1v2]),
    ct:pal("- delete key2"),
    ok = helpers:call(Config, Node3, khepri, delete, [StoreId, [key2]]),
    ct:pal("- set key3:value3v1"),
    ok = helpers:call(Config, Node3, khepri, put, [StoreId, [key3], value3v1]),
    ct:pal("- set key4:value4v1"),
    ok = helpers:call(Config, Node3, khepri, put, [StoreId, [key4], value4v1]),

    ct:pal("Register projection ~ts on node ~s", [ProjectionName3, Node3]),
    helpers:call(Config, Node3,
      khepri, register_projection,
      [StoreId, [?KHEPRI_WILDCARD_STAR_STAR], Projection3]),
    ct:pal("Unregister projection ~ts on node ~s", [ProjectionName2, Node3]),
    helpers:call(Config, Node3,
      khepri, unregister_projections, [StoreId, [ProjectionName2]]),

    ct:pal("Send many commands and request a snapshot"),
    [ok = helpers:call(Config, Node3, khepri, put, [StoreId, [key5], value5v1])
     || _ <- lists:seq(1, 20)],

    Reason = io_lib:format("from test ~s:~s:~b", [?MODULE, ?FUNCTION_NAME, ?LINE]),
    ok = helpers:call(
           Config, Node3,
           khepri_machine, request_snapshot, [StoreId, Reason, #{}]),
    await_snapshot_index(khepri_cluster:node_to_member(StoreId, Node3), 20),

    ct:pal("Restart cluster member ~s", [Node1]),
    {ok, StoreId} = helpers:call(
                      Config, Node1,
                      khepri, start, [RaSystem, RaServerConfig]),

    %% Execute a command with local-reply from Node1 - this will ensure that
    %% we block until Node1 has caught up with the latest changes before we
    %% check its projection table. We have to retry the command a few times
    %% if it times out to deal with CI runners with few schedulers.
    ok = put_with_retry(
           Config, StoreId, Node1,
           [key5], value5v1, #{reply_from => local}),
    ?assertEqual(
      value5v1,
      helpers:call(
        Config, Node1, ets, lookup_element, [ProjectionName1, [key5], 2])),

    ct:pal("Contents of projection table '~ts'", [ProjectionName1]),
    [begin
         Contents = helpers:call(
                      Config, Node, ets, tab2list, [ProjectionName1]),
         ct:pal("- node ~ts:~n~p", [Node, Contents])
     end || Node <- Nodes],

    [begin
         ?assertEqual(
           value1v2,
           helpers:call(
             Config, Node, ets, lookup_element, [ProjectionName1, [key1], 2])),
         ?assertEqual(
           false,
           helpers:call(Config, Node, ets, member, [ProjectionName1, [key2]])),
         ?assertEqual(
           value3v1,
           helpers:call(
             Config, Node, ets, lookup_element, [ProjectionName1, [key3], 2])),
         ?assertEqual(
           value4v1,
           helpers:call(
             Config, Node, ets, lookup_element, [ProjectionName1, [key4], 2]))
     end || Node <- Nodes],

    %% Ensure that the projections themselves are also updated on Node1.
    %% ProjectionName2 was unregistered and ProjectionName3 was registered.
    ?assertEqual(
      undefined,
      helpers:call(Config, Node1, ets, info, [ProjectionName2])),
    ?assertEqual(
      value1v2,
      helpers:call(
        Config, Node1, ets, lookup_element, [ProjectionName3, [key1], 2])),

    ok.

put_with_retry(Config, StoreId, Node, Key, Value, Options) ->
   put_with_retry(Config, StoreId, Node, Key, Value, Options, 10).

put_with_retry(Config, StoreId, Node, Key, Value, Options, Retries) ->
   ct:pal("- put (~p) '~p':'~p' (try ~b)", [Node, Key, Value, 10 - Retries]),
   Ret = helpers:call(
           Config, Node, khepri, put, [StoreId, Key, Value, Options]),
   case Ret of
      {error, timeout} = Err ->
         case Retries of
            0 ->
               erlang:error({?FUNCTION_NAME, [{actual, Err}]});
            _ ->
               timer:sleep(10),
               put_with_retry(
                 Config, StoreId, Node, Key, Value, Options, Retries - 1)
         end;
      _ ->
         Ret
   end.

async_command_leader_change_in_three_node_cluster(Config) ->
    PropsPerNode = ?config(ra_system_props, Config),
    [Node1, Node2, Node3] = Nodes = maps:keys(PropsPerNode),

    %% We assume all nodes are using the same Ra system name & store ID.
    RaSystem = helpers:get_ra_system_name(Config),
    StoreId = RaSystem,

    ct:pal("Start database + cluster nodes"),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri:start() from node ~s", [Node]),
              ?assertEqual(
                 {ok, StoreId},
                 helpers:call(
                   Config, Node, khepri, start, [RaSystem, StoreId]))
      end, Nodes),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri_cluster:join() from node ~s", [Node]),
              ?assertEqual(
                 ok,
                 helpers:call(
                   Config, Node, khepri_cluster, join, [StoreId, Node3]))
      end, [Node1, Node2]),

    LeaderId = helpers:get_leader_in_store(Config, StoreId, Nodes),
    {StoreId, LeaderNode} = LeaderId,

    ct:pal("Send an async command from the leader node ~s", [LeaderNode]),
    ok = erpc:call(
           LeaderNode,
           fun() ->
                 %% The async helpers:call will succeed because this member is
                 %% the leader.
                 CorrelationId = 1,
                 Extra = #{async => CorrelationId},
                 ok = khepri:put(StoreId, [foo], ?NO_PAYLOAD, Extra),
                 RaEvent = receive
                              {ra_event, _, _} = Event ->
                                 Event
                           after
                              5_000 ->
                                 throw(timeout)
                           end,
                 ?assertMatch(
                   [{CorrelationId, {ok, _}}],
                   khepri:handle_async_ret(StoreId, RaEvent))
           end),

    [FollowerNode, _] = Nodes -- [LeaderNode],
    ct:pal("Send async commands from a follower node ~s", [FollowerNode]),
    ok = erpc:call(
           FollowerNode,
           fun() ->
                 CorrelationId = 1,
                 Extra2 = #{async => CorrelationId},
                 ok = khepri:put(StoreId, [foo], ?NO_PAYLOAD, Extra2),
                 RaEvent2 = receive
                               {ra_event, _, _} = Event2 ->
                                  Event2
                            after
                               1_000 ->
                                  throw(timeout)
                            end,
                 ?assertMatch(
                   [{CorrelationId, {ok, _}}],
                   khepri:handle_async_ret(StoreId, RaEvent2))
           end),
    ok.

%% This testcase tries to reproduce a bug discovered while working on the
%% following patch:
%% https://github.com/rabbitmq/rabbitmq-server/pull/10472
%%
%% `ra:process_command()' may return an error but the command may still be
%% appended to the log. The current retry mechanism calls
%% `ra:process_command()' again after some specific errors. Therefore, the
%% command may be appended twice and thus executed twice.
%%
%% For transactions in particular, this can be a problem because the caller
%% will receive the return value of the second run, not the first.
%%
%% In this testcase, we reproduce the situation by starting a process that
%% spams the Khepri store with transactions that bump a counter. Concurrently,
%% we add and remove a cluster member to trigger an election. At the end, we
%% compare the number of transactions to the counter value. They must be the
%% same.

spam_txs_during_election(Config) ->
    PropsPerNode = ?config(ra_system_props, Config),
    [Node1, Node2] = Nodes = maps:keys(PropsPerNode),

    %% We assume all nodes are using the same Ra system name & store ID.
    RaSystem = helpers:get_ra_system_name(Config),
    StoreId = RaSystem,

    ct:pal("Start database on each node"),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri:start() from node ~s", [Node]),
              ?assertEqual(
                 {ok, StoreId},
                 helpers:call(
                   Config, Node, khepri, start, [RaSystem, StoreId]))
      end, Nodes),

    %% The first process to spam the Khepri store is here to make sure the test
    %% base is ok. We don't expect any failure at this stage.
    Parent = self(),
    {Pid1, MRef1} = spawn_monitor(
                      fun() ->
                              bump_counter_proc(
                                Config, Parent, Node1, StoreId, 0)
                      end),
    timer:sleep(500),

    ct:pal("Node ~s joins node ~s", [Node2, Node1]),
    ?assertEqual(
       ok,
       helpers:call(Config, Node2, khepri_cluster, join, [StoreId, Node1])),

    ct:pal("Asking spammer process #1 ~0p to stop", [Pid1]),
    Pid1 ! stop,
    Runs1 = receive
                {'DOWN', MRef1, _, Pid1, Reason1} ->
                    ?assertEqual(normal, Reason1),
                    receive {runs, R1} -> R1 end
            end,
    ct:pal("Spammer process #1 ~0p ran transaction ~b times", [Pid1, Runs1]),

    %% The real test starts here: we have a cluster of two nodes and we are
    %% about to remove the initial one which must be the leader. This will stop
    %% that leader process that answers transactions and it should return an
    %% `{error, shutdown}' error. The retry mechanism will submit the
    %% transaction again.
    %%
    %% The spammer process is started on the second node, the one that will
    %% become the leader, just because the first one will go away. The
    %% important part is that its requests will first go to the leader on node
    %% 1 first, then at some point will go to the new leader on node 2.
    {Pid2, MRef2} = spawn_monitor(
                      fun() ->
                              bump_counter_proc(
                                Config, Parent, Node2, StoreId, Runs1)
                      end),
    timer:sleep(500),

    ct:pal("Node ~s leaves node ~s", [Node1, Node2]),
    ?assertEqual(
       ok,
       helpers:call(Config, Node1, khepri_cluster, reset, [StoreId])),
    timer:sleep(500),

    ct:pal("Asking spammer process #2 ~0p to stop", [Pid2]),
    Pid2 ! stop,
    _Runs = receive
                {'DOWN', MRef2, _, Pid2, Reason2} ->
                    ?assertEqual(normal, Reason2),
                    receive {runs, R2} -> R2 end
            end,

    ok.

bump_counter_proc(Config, Parent, Node, StoreId, Runs) ->
    receive
        stop ->
            ct:pal(
              "Spammer process ~0p exiting after ~b runs",
              [self(), Runs]),
            Parent ! {runs, Runs},
            ok
    after 0 ->
              NewRuns = Runs + 1,
              ?LOG_INFO(
                 "Transaction run #~b on node ~0p",
                 [NewRuns, Node]),
              Ret = helpers:call(Config,
                                 Node, khepri, transaction,
                                 [StoreId, fun bump_counter_tx/0, rw,
                                  #{reply_from => leader}]),
              ?LOG_INFO(
                 "Transaction returned ~p after ~b runs",
                 [Ret, NewRuns]),
              ?assertEqual({counter, NewRuns}, Ret),
              bump_counter_proc(Config, Parent, Node, StoreId, NewRuns)
    end.

bump_counter_tx() ->
    Path = [counter],
    {ok, Counter} = khepri_tx:get_or(Path, 0),
    NewCounter = Counter + 1,
    ok = khepri_tx:put(Path, NewCounter),
    {counter, NewCounter}.

spam_changes_during_unregister_projections(Config) ->
    %% We helpers:call `khepri_projection:new/2' on the local node and thus
    %% need Khepri.
    ?assertMatch({ok, _}, application:ensure_all_started(khepri)),
    ProjectionName = ?MODULE,

    PropsPerNode = ?config(ra_system_props, Config),
    [Node1, Node2, Node3] = Nodes = maps:keys(PropsPerNode),

    %% We assume all nodes are using the same Ra system name & store ID.
    RaSystem = helpers:get_ra_system_name(Config),
    StoreId = RaSystem,

    ct:pal("Start database + cluster nodes"),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri:start() from node ~s", [Node]),
              ?assertEqual(
                 {ok, StoreId},
                 helpers:call(
                   Config, Node, khepri, start, [RaSystem, StoreId]))
      end, Nodes),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri_cluster:join() from node ~s", [Node]),
              ?assertEqual(
                 ok,
                 helpers:call(
                   Config, Node, khepri_cluster, join, [StoreId, Node3]))
      end, [Node1, Node2]),

    ct:pal("Register projection on node ~s", [Node1]),
    Projection = khepri_projection:new(
                   ProjectionName, fun(Path, Payload) -> {Path, Payload} end),
    helpers:call(Config, Node1,
      khepri, register_projection,
      [StoreId, [?KHEPRI_WILDCARD_STAR_STAR], Projection]),

    ct:pal("Start the spammer process"),
    Path = [key],
    Parent = self(),
    {Pid, MRef} = spawn_monitor(
                    fun() ->
                          spam_async_changes(
                            Config, Parent, Node1, StoreId, Path, 0)
                    end),
    timer:sleep(50),

    ct:pal("Unregistering the projection"),
    helpers:call(Config,
      Node1, khepri, unregister_projections, [StoreId, [ProjectionName]]),

    ?assertEqual(
      undefined,
      helpers:call(Config, Node1, ets, info, [ProjectionName])),

    timer:sleep(50),

    ct:pal("Asking spammer process ~0p to stop", [Pid]),
    Pid ! stop,
    Runs = receive
               {'DOWN', MRef, _, Pid, Reason1} ->
                   ?assertEqual(normal, Reason1),
                   receive {runs, R} -> R end
           end,
    ct:pal("Spammer process ~0p sent ~b async commands", [Pid, Runs]),

    ok.

spam_async_changes(Config, Parent, Node, StoreId, Path, Runs) ->
    receive
        stop ->
            ct:pal(
              "Spammer process ~0p exiting after ~b runs",
              [self(), Runs]),
            Parent ! {runs, Runs},
            ok
    after 0 ->
              NewRuns = Runs + 1,
              ?LOG_INFO("Update run #~b on node ~0p", [NewRuns, Node]),
              ok = helpers:call(Config,
                     Node, khepri, put,
                     [StoreId, Path, NewRuns, #{async => true}]),
              spam_async_changes(
                Config, Parent, Node, StoreId, Path, NewRuns)
    end.

can_wait_for_effective_behaviour(Config) ->
    PropsPerNode = ?config(ra_system_props, Config),
    [FirstNode | OtherNodes] = Nodes = maps:keys(PropsPerNode),

    %% We assume all nodes are using the same Ra system name & store ID.
    RaSystem = helpers:get_ra_system_name(Config),
    StoreId = RaSystem,

    ct:pal(
      "khepri_cluster:wait_for_effective_behaviour() without a running store",
      []),
    ?assertMatch(
       {error, ?khepri_error(effective_machine_version_not_defined, _)},
       helpers:call(
         Config, FirstNode,
         khepri_cluster, wait_for_effective_behaviour,
         [StoreId, uniform_write_ret, 500])),

    ct:pal("Start database + cluster nodes"),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri:start() from node ~s", [Node]),
              ?assertEqual(
                 {ok, StoreId},
                 helpers:call(
                   Config, Node, khepri, start, [RaSystem, StoreId]))
      end, Nodes),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri_cluster:join() from node ~s", [Node]),
              ?assertEqual(
                 ok,
                 helpers:call(
                   Config, Node, khepri_cluster, join, [StoreId, FirstNode]))
      end, OtherNodes),

    ct:pal("Wait for the `uniform_write_ret` behaviour"),
    lists:foreach(
      fun(Node) ->
              ct:pal(
                "- khepri_cluster:wait_for_effective_behaviour() from node ~s",
                [Node]),
              ?assertEqual(
                 ok,
                 helpers:call(
                   Config, Node,
                   khepri_cluster, wait_for_effective_behaviour,
                   [{StoreId, Node}, uniform_write_ret])),

              ?assertMatch(
                 {error,
                  ?khepri_error(unknown_api_hehaviour, _)},
                 helpers:call(
                   Config, Node,
                   khepri_cluster, wait_for_effective_behaviour,
                   [{StoreId, Node}, random_unknown_behaviour]))
      end, Nodes),

    ct:pal(
      "khepri_cluster:wait_for_effective_machine_version() with `latest`",
      []),
    ?assertEqual(
       ok,
       helpers:call(
         Config, FirstNode,
         khepri_cluster, wait_for_effective_machine_version,
         [{StoreId, FirstNode}, latest])),

    ct:pal(
      "khepri_cluster:wait_for_effective_machine_version() with unsupported "
      "version",
      []),
    ?assertMatch(
       {error, timeout},
       helpers:call(
         Config, FirstNode,
         khepri_cluster, wait_for_effective_machine_version,
         [{StoreId, FirstNode}, 1000000, 500])).

trigger_based_on_process_event_works(Config) ->
    RaSystem = helpers:get_ra_system_name(Config),
    StoreId = RaSystem,

    ct:pal("Start database"),
    ?assertEqual(
       {ok, StoreId},
       khepri:start(RaSystem, StoreId)),

    TriggerId = ?FUNCTION_NAME,
    Pid = start_monitored_proc(),
    EventFilter = khepri_evf:process(Pid),
    StoredProcPath = [sproc],

    ct:pal("Put store procedure"),
    SprocRet = ?FUNCTION_NAME,
    ?assertEqual(
       ok,
       khepri:put(StoreId, StoredProcPath, make_sproc(self(), SprocRet))),

    ct:pal("Register trigger"),
    ?assertEqual(
       ok,
       khepri:register_trigger(
         StoreId, TriggerId, EventFilter, StoredProcPath)),

    ct:pal("Terminate process to trigger the stored procedure"),
    Pid ! stop,

    ct:pal("Wait for the trigger message from the leader node"),
    receive
        {sproc, SprocRet, Node, _Props} when Node =:= node() ->
            ok
    after 60000 ->
              ct:pal(
                "Messages in inbox:~n~p",
                [erlang:process_info(self(), messages)]),
              ct:fail("Did not receive the expected message from the trigger")
    end,

    ct:pal("Stop database"),
    ?assertEqual(ok, khepri:stop(StoreId)),

    ok.

process_event_is_delayed_during_node_down_1(Config) ->
    PropsPerNode = ?config(ra_system_props, Config),
    PeerPerNode = ?config(peer_nodes, Config),
    [Node1, _Node2, Node3] = Nodes = maps:keys(PropsPerNode),

    %% We assume all nodes are using the same Ra system name & store ID.
    RaSystem = helpers:get_ra_system_name(Config),
    StoreId = RaSystem,

    ct:pal("Start database + cluster nodes"),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri:start() from node ~s", [Node]),
              ?assertEqual(
                 {ok, StoreId},
                 helpers:call(
                   Config, Node, khepri, start, [RaSystem, StoreId]))
      end, Nodes),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri_cluster:join() from node ~s", [Node]),
              ?assertEqual(
                 ok,
                 helpers:call(
                   Config, Node, khepri_cluster, join, [StoreId, Node1]))
      end, Nodes -- [Node1]),

    TriggerId = ?FUNCTION_NAME,
    MonitoredProcNode = Node3,
    Pid = helpers:call(
            Config, MonitoredProcNode, ?MODULE, start_monitored_proc, []),
    EventFilter = khepri_evf:process(Pid),
    StoredProcPath = [sproc],
    Path = [foo],

    ct:pal("Put a tree node with a keep_while condition on the process"),
    ?assertEqual(
       ok,
       helpers:call(
         Config, Node1,
         khepri, put, [StoreId, Path, foo_value, #{keep_while => Pid}])),

    ct:pal("Put store procedure"),
    ?assertEqual(
       ok,
       helpers:call(
         Config, Node1,
         khepri, put,
         [StoreId, StoredProcPath, make_sproc(self(), TriggerId)])),

    ct:pal("Register trigger"),
    ?assertEqual(
       ok,
       helpers:call(
         Config, Node1,
         khepri, register_trigger,
         [StoreId, TriggerId, EventFilter, StoredProcPath])),

    ct:pal(
      "Stop node ~s to trigger the process monitor",
      [MonitoredProcNode]),
    Peer = proplists:get_value(MonitoredProcNode, PeerPerNode),
    ?assertEqual(ok, helpers:stop_erlang_node(MonitoredProcNode, Peer)),

    receive
        {sproc, TriggerId, _LeaderNode, _Event} ->
            ct:fail(
              "Received the stored proc message before the monitored node "
              "came back up")
    after 2000 ->
              ok
    end,

    ct:pal(
      "Restart node ~s to trigger the node monitor",
      [MonitoredProcNode]),
    {ok, NewPeer, _Node} = peer:start(#{name => MonitoredProcNode,
                                        wait_boot => infinity,
                                        connection => standard_io}),
    ?assertEqual(pong, peer:call(NewPeer, net_adm, ping, [Node1])),
    peer:stop(NewPeer),

    {_, LeaderNode} = helpers:get_leader_in_store(Config, StoreId, Nodes),

    ct:pal("Wait for the trigger message from the leader node"),
    receive
        {sproc, TriggerId, LeaderNode, Event} ->
            ct:pal("Process event: ~p", [Event]),
            ?assertMatch(
               #khepri_trigger{event = #{pid := Pid,
                                         change := {'DOWN', Reason}}}
                 when Reason =:= noproc orelse
                      Reason =:= noconnection,
               Event),
            ok
    after 60000 ->
              ct:pal(
                "Messages in inbox:~n~p",
                [erlang:process_info(self(), messages)]),
              ct:fail(
                "Did not receive the expected message from the "
                "trigger from ~s",
                [LeaderNode])
    end,

    ?assertMatch(
       {error, ?khepri_error(node_not_found, #{node_path := Path})},
       helpers:call(Config, Node1, khepri, get, [StoreId, Path])),
    ok.

process_event_is_delayed_during_node_down_2(Config) ->
    PropsPerNode = ?config(ra_system_props, Config),
    PeerPerNode = ?config(peer_nodes, Config),
    [Node1, _Node2, Node3] = Nodes = maps:keys(PropsPerNode),

    %% We assume all nodes are using the same Ra system name & store ID.
    RaSystem = helpers:get_ra_system_name(Config),
    StoreId = RaSystem,

    ct:pal("Start database + cluster nodes"),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri:start() from node ~s", [Node]),
              ?assertEqual(
                 {ok, StoreId},
                 helpers:call(
                   Config, Node, khepri, start, [RaSystem, StoreId]))
      end, Nodes),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri_cluster:join() from node ~s", [Node]),
              ?assertEqual(
                 ok,
                 helpers:call(
                   Config, Node, khepri_cluster, join, [StoreId, Node1]))
      end, Nodes -- [Node1]),

    TriggerId = ?FUNCTION_NAME,
    MonitoredProcNode = Node3,
    Pid = helpers:call(
            Config, MonitoredProcNode, ?MODULE, start_monitored_proc, []),
    EventFilter = khepri_evf:process(Pid),
    StoredProcPath = [sproc],
    Path = [foo],

    ct:pal("Put a tree node with a keep_while condition on the process"),
    ?assertEqual(
       ok,
       helpers:call(
         Config, Node1,
         khepri, put, [StoreId, Path, foo_value, #{keep_while => Pid}])),

    ct:pal("Put store procedure"),
    ?assertEqual(
       ok,
       helpers:call(
         Config, Node1,
         khepri, put,
         [StoreId, StoredProcPath, make_sproc(self(), TriggerId)])),

    ct:pal("Register trigger"),
    ?assertEqual(
       ok,
       helpers:call(
         Config, Node1,
         khepri, register_trigger,
         [StoreId, TriggerId, EventFilter, StoredProcPath])),

    ct:pal(
      "Stop node ~s to trigger the process monitor",
      [MonitoredProcNode]),
    Peer = proplists:get_value(MonitoredProcNode, PeerPerNode),
    ?assertEqual(ok, helpers:stop_erlang_node(MonitoredProcNode, Peer)),

    receive
        {sproc, TriggerId, _LeaderNode, _Event} ->
            ct:fail(
              "Received the stored proc message before the monitored node "
              "came back up")
    after 2000 ->
              ok
    end,

    ct:pal("Remove node ~s from cluster", [MonitoredProcNode]),
    ?assertMatch(
       {ok, _, _},
       helpers:call(
         Config, Node1,
         ra, remove_member,
         [{StoreId, Node1}, {StoreId, MonitoredProcNode}, infinity])),

    {_, LeaderNode} = helpers:get_leader_in_store(Config, StoreId, Nodes),

    ct:pal("Wait for the trigger message from the leader node"),
    receive
        {sproc, TriggerId, LeaderNode, Event} ->
            ct:pal("Process event: ~p", [Event]),
            ?assertMatch(
               #khepri_trigger{event = #{pid := Pid,
                                         change := {'DOWN', Reason}}}
                 when Reason =:= noproc orelse
                      Reason =:= noconnection,
               Event),
            ok
    after 60000 ->
              ct:pal(
                "Messages in inbox:~n~p",
                [erlang:process_info(self(), messages)]),
              ct:fail(
                "Did not receive the expected message from the "
                "trigger from ~s",
                [LeaderNode])
    end,

    ?assertMatch(
       {error, ?khepri_error(node_not_found, #{node_path := Path})},
       helpers:call(Config, Node1, khepri, get, [StoreId, Path])),
    ok.

process_event_is_delayed_during_node_down_3(Config) ->
    PropsPerNode = ?config(ra_system_props, Config),
    PeerPerNode = ?config(peer_nodes, Config),
    [Node1, Node2, Node3] = maps:keys(PropsPerNode),

    %% Compared to `process_event_is_delayed_during_node_down_1', we only
    %% cluster the first two nodes. Therefore, the monitored process will run
    %% on a node that is outside of the Khepri cluster.
    Nodes = [Node1, Node2],

    %% We assume all nodes are using the same Ra system name & store ID.
    RaSystem = helpers:get_ra_system_name(Config),
    StoreId = RaSystem,

    ct:pal("Start database + cluster nodes"),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri:start() from node ~s", [Node]),
              ?assertEqual(
                 {ok, StoreId},
                 helpers:call(
                   Config, Node, khepri, start, [RaSystem, StoreId]))
      end, Nodes),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri_cluster:join() from node ~s", [Node]),
              ?assertEqual(
                 ok,
                 helpers:call(
                   Config, Node, khepri_cluster, join, [StoreId, Node1]))
      end, Nodes -- [Node1]),

    TriggerId = ?FUNCTION_NAME,
    MonitoredProcNode = Node3,
    Pid = helpers:call(
            Config, MonitoredProcNode, ?MODULE, start_monitored_proc, []),
    EventFilter = khepri_evf:process(Pid),
    StoredProcPath = [sproc],
    Path = [foo],

    ct:pal("Put a tree node with a keep_while condition on the process"),
    ?assertEqual(
       ok,
       helpers:call(
         Config, Node1,
         khepri, put, [StoreId, Path, foo_value, #{keep_while => Pid}])),

    ct:pal("Put store procedure"),
    ?assertEqual(
       ok,
       helpers:call(
         Config, Node1,
         khepri, put,
         [StoreId, StoredProcPath, make_sproc(self(), TriggerId)])),

    ct:pal("Register trigger"),
    ?assertEqual(
       ok,
       helpers:call(
         Config, Node1,
         khepri, register_trigger,
         [StoreId, TriggerId, EventFilter, StoredProcPath])),

    ct:pal(
      "Stop database on leader node ~s (quorum is maintained)",
      [Node1]),
    Peer = proplists:get_value(MonitoredProcNode, PeerPerNode),
    ?assertEqual(ok, helpers:stop_erlang_node(MonitoredProcNode, Peer)),

    {_, LeaderNode} = helpers:get_leader_in_store(Config, StoreId, Nodes),

    ct:pal("Wait for the trigger message from the leader node"),
    receive
        {sproc, TriggerId, LeaderNode, Event} ->
            ct:pal("Process event: ~p", [Event]),
            ?assertMatch(
               #khepri_trigger{event = #{pid := Pid,
                                         change := {'DOWN', noconnection}}},
               Event),
            ok
    after 60000 ->
              ct:pal(
                "Messages in inbox:~n~p",
                [erlang:process_info(self(), messages)]),
              ct:fail(
                "Did not receive the expected message from the "
                "trigger from ~s",
                [LeaderNode])
    end,

    ?assertMatch(
       {error, ?khepri_error(node_not_found, #{node_path := Path})},
       helpers:call(Config, Node1, khepri, get, [StoreId, Path])),
    ok.

trigger_runs_on_leader(Config) ->
    trigger_runs_on_where(Config, ?FUNCTION_NAME, leader).

trigger_runs_on_follower(Config) ->
    PropsPerNode = ?config(ra_system_props, Config),
    [Node1 | _] = maps:keys(PropsPerNode),
    trigger_runs_on_where(Config, ?FUNCTION_NAME, {member, Node1}).

trigger_runs_on_local_member(Config) ->
    trigger_runs_on_where(Config, ?FUNCTION_NAME, local).

trigger_runs_on_all_members(Config) ->
    trigger_runs_on_where(Config, ?FUNCTION_NAME, all_members).

trigger_runs_on_leader_if_non_member_target(Config) ->
    trigger_runs_on_where(Config, ?FUNCTION_NAME, {member, node()}).

trigger_runs_on_where(Config, Testcase, Where) ->
    PropsPerNode = ?config(ra_system_props, Config),
    [Node1, Node2, Node3] = Nodes = maps:keys(PropsPerNode),

    %% We assume all nodes are using the same Ra system name & store ID.
    RaSystem = helpers:get_ra_system_name(Config),
    StoreId = RaSystem,

    ct:pal("Start database + cluster nodes"),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri:start() from node ~s", [Node]),
              ?assertEqual(
                 {ok, StoreId},
                 helpers:call(
                   Config, Node, khepri, start, [RaSystem, StoreId]))
      end, Nodes),
    lists:foreach(
      fun(Node) ->
              ct:pal("- khepri_cluster:join() from node ~s", [Node]),
              ?assertEqual(
                 ok,
                 helpers:call(
                   Config, Node, khepri_cluster, join, [StoreId, Node3]))
      end, [Node1, Node2]),

    Path = [foo],
    EventFilter = khepri_evf:tree(Path),
    StoredProcPath = [sproc],

    ct:pal("Put store procedure"),
    ?assertEqual(
       ok,
       helpers:call(
         Config, Node1,
         khepri, put,
         [StoreId, StoredProcPath, make_sproc(self(), Testcase)])),

    ct:pal("Register trigger"),
    RegisterNode = Node2,
    ?assertEqual(
       ok,
       helpers:call(
         Config, RegisterNode,
         khepri, register_trigger,
         [StoreId, Testcase, EventFilter, StoredProcPath,
          #{where => Where}])),

    ct:pal("Put a value in the store to trigger the stored procedure"),
    ?assertEqual(
       ok,
       helpers:call(Config, Node1, khepri, put, [StoreId, Path, value])),

    case Where of
        leader ->
            {_, LeaderNode} = helpers:get_leader_in_store(
                                Config, StoreId, Nodes),

            ct:pal("Wait for the trigger message from the leader node"),
            receive
                {sproc, Testcase, LeaderNode, _Props1} ->
                    ok
            after 60000 ->
                      ct:pal(
                        "Messages in inbox:~n~p",
                        [erlang:process_info(self(), messages)]),
                      ct:fail(
                        "Did not receive the expected message from the "
                        "trigger from ~s",
                        [LeaderNode])
            end,
            receive
                {sproc, Testcase, _MemberNode, _Props2} = Message ->
                    ct:fail(
                      "Received an unexpected message from the trigger:~n~p",
                      [Message])
            after 1000 ->
                      ok
            end;
        {member, MemberNode}
          when MemberNode =:= Node1 orelse
               MemberNode =:= Node2 orelse
               MemberNode =:= Node3 ->
            %% We ensure the target member is not the leader.
            {_, LeaderNode} = helpers:get_leader_in_store(
                                Config, StoreId, Nodes),
            [FutureLeader | _] = Nodes -- [MemberNode, LeaderNode],
            ct:pal(
              "Transter leadership from ~s to ~s",
              [LeaderNode, FutureLeader]),
            ?assertEqual(
               ok,
               helpers:call(
                 Config, Node1, ra, transfer_leadership,
                 [{StoreId, LeaderNode}, {StoreId, FutureLeader}])),

            WantedLeaderId = {StoreId, FutureLeader},
            wait_for_leader_to_be(Config, WantedLeaderId),
            lists:foreach(
              fun(Node) ->
                      ?assertEqual(
                         WantedLeaderId,
                         helpers:get_leader_in_store(
                           Config, StoreId, [Node])),
                      ?assertNotEqual(FutureLeader, MemberNode)
              end, Nodes),

            ct:pal("Wait for the trigger message from a follower node"),
            receive
                {sproc, Testcase, MemberNode, _Props1} ->
                    ok
            after 60000 ->
                      ct:pal(
                        "Messages in inbox:~n~p",
                        [erlang:process_info(self(), messages)]),
                      ct:fail(
                        "Did not receive the expected message from the "
                        "trigger from ~s",
                        [MemberNode])
            end,
            receive
                {sproc, Testcase, _MemberNode, _Props2} = Message ->
                    ct:fail(
                      "Received an unexpected message from the trigger:~n~p",
                      [Message])
            after 1000 ->
                      ok
            end;
        {member, _NonMemberNode} ->
            %% The target node is not part of the cluster. In this case, the
            %% message comes from the leader.
            {_, LeaderNode} = helpers:get_leader_in_store(
                                Config, StoreId, Nodes),

            ct:pal("Wait for the trigger message from the leader node"),
            receive
                {sproc, Testcase, LeaderNode, _Props1} ->
                    ok
            after 60000 ->
                      ct:pal(
                        "Messages in inbox:~n~p",
                        [erlang:process_info(self(), messages)]),
                      ct:fail(
                        "Did not receive the expected message from the "
                        "trigger from ~s",
                        [LeaderNode])
            end,
            receive
                {sproc, Testcase, _MemberNode, _Props2} = Message ->
                    ct:fail(
                      "Received an unexpected message from the trigger:~n~p",
                      [Message])
            after 1000 ->
                      ok
            end;
        local ->
            ct:pal("Wait for the trigger message from the local node"),
            receive
                {sproc, Testcase, RegisterNode, _Props1} ->
                    ok
            after 60000 ->
                      ct:pal(
                        "Messages in inbox:~n~p",
                        [erlang:process_info(self(), messages)]),
                      ct:fail(
                        "Did not receive the expected message from the "
                        "trigger from ~s",
                        [RegisterNode])
            end,
            receive
                {sproc, Testcase, _MemberNode, _Props2} = Message ->
                    ct:fail(
                      "Received an unexpected message from the trigger:~n~p",
                      [Message])
            after 1000 ->
                      ok
            end;
        all_members ->
            ct:pal("Wait for the trigger message from members"),
            lists:foreach(
              fun(Node) ->
                      receive
                          {sproc, Testcase, Node, _Props1} ->
                              ok
                      after 60000 ->
                                ct:pal(
                                  "Messages in inbox:~n~p",
                                  [erlang:process_info(self(), messages)]),
                                ct:fail(
                                  "Did not receive the expected message "
                                  "from the trigger from ~s",
                                  [Node])
                      end
              end, Nodes),
            receive
                {sproc, Testcase, _MemberNode, _Props2} = Message ->
                    ct:fail(
                      "Received an unexpected message from the trigger:~n~p",
                      [Message])
            after 1000 ->
                      ok
            end
    end,
    ok.

make_sproc(Pid, Testcase) ->
    fun(Props) ->
            Pid ! {sproc, Testcase, node(), Props}
    end.

start_monitored_proc() ->
    spawn(fun() ->
                  receive
                      _ ->
                          ok
                  end
          end).

wait_for_leader_to_be(Config, WantedLeaderId) ->
    PropsPerNode = ?config(ra_system_props, Config),
    Nodes = maps:keys(PropsPerNode),
    wait_for_leader_to_be(Config, WantedLeaderId, Nodes, 60000).

wait_for_leader_to_be(
  Config,
  {StoreId, _LeaderNode} = WantedLeaderId,
  [Node | Rest] = Nodes,
  TimeLeft) when TimeLeft >= 0 ->
    LeaderId = helpers:call(
                 Config, Node, ra_leaderboard, lookup_leader, [StoreId]),
    case LeaderId of
        WantedLeaderId ->
            wait_for_leader_to_be(Config, WantedLeaderId, Rest, TimeLeft);
        _ ->
            Sleep = 500,
            timer:sleep(Sleep),
            TimeLeft1 = TimeLeft - Sleep,
            wait_for_leader_to_be(Config, WantedLeaderId, Nodes, TimeLeft1)
    end;
wait_for_leader_to_be(_Config, _WantedLeaderId, [], _TimeLeft) ->
    ok;
wait_for_leader_to_be(_Config, WantedLeaderId, [Node | _], TimeLeft)
  when TimeLeft < 0 ->
    ct:fail(
      "Timeout while waiting for leader to become ~0p on node ~p",
      [WantedLeaderId, Node]).

trigger_options_rejected_before_v3(Config) ->
    RaSystem = helpers:get_ra_system_name(Config),
    StoreId = RaSystem,

    MacVer = 2,
    meck:new(khepri_machine, [passthrough, no_link]),
    meck:expect(khepri_machine, version, fun() -> MacVer end),

    ct:pal("Start database"),
    ?assertEqual(
       {ok, StoreId},
       khepri:start(RaSystem, StoreId)),

    TriggerId = ?FUNCTION_NAME,
    Path = [foo],
    EventFilter = khepri_evf:tree(Path),
    StoredProcPath = [sproc],

    TriggerOptions = #{where => {member, node()}},
    ?assertError(
       ?khepri_exception(
          unsupported_trigger_options,
          #{trigger_id := TriggerId,
            event_filter := EventFilter,
            options := TriggerOptions}),
       khepri:register_trigger(
         StoreId, TriggerId, EventFilter, StoredProcPath, TriggerOptions)),

    ?assertEqual(
       ok,
       khepri:register_trigger(
         StoreId, TriggerId, EventFilter, StoredProcPath)),

    ct:pal("Stop database"),
    ?assertEqual(
       ok,
       khepri:stop(StoreId)),

    meck:unload(khepri_machine),
    ok.

process_based_keep_while_rejected_before_v3(Config) ->
    RaSystem = helpers:get_ra_system_name(Config),
    StoreId = RaSystem,

    MacVer = 2,
    meck:new(khepri_machine, [passthrough, no_link]),
    meck:expect(khepri_machine, version, fun() -> MacVer end),

    ct:pal("Start database"),
    ?assertEqual(
       {ok, StoreId},
       khepri:start(RaSystem, StoreId)),

    Path = [foo],
    Value = foo_value,

    ?assertError(
       ?khepri_exception(
          unsupported_process_based_keep_while,
          #{node_path := Path}),
       khepri:put(StoreId, Path, Value, #{keep_while => self()})),

    ct:pal("Stop database"),
    ?assertEqual(ok, khepri:stop(StoreId)),

    meck:unload(khepri_machine),
    ok.
