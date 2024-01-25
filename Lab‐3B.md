![..](https://github.com/NUISTGY/MIT-6.824-Raft/blob/lab-3a/doc/snapshot1.png?raw=true)
![..](https://github.com/NUISTGY/MIT-6.824-Raft/blob/lab-3a/doc/snapshot2.png?raw=true)
kv层传递通知raft落地snapshot并截断日志，本质上是实现了日志压缩和快照两个功能，涉及的全是都是已apply的日志
快照其实就是为了kv层数据的快速恢复，当然也为了raft层状态参数和日志的快速恢复
日志压缩其实就是丢弃已经被快照状态之前的所有日志，减少rf.LogEntry日志的大小，提高系统的吞吐量

rf.persister.SaveStateAndSnapshot(rf.raftStateForPersist(), snapshot)
分两部分：
一是raft状态和日志数据raftState，是执行时刻raft的状态
二是kvStore、seqMap作为snapshot，是kv层lastAppliedIndex之后的kvStore、seqMap的状态

关于snapshootLoop函数中的死锁问题：
raft层持有rf.mu向applyCh写入可能阻塞，此时如果kv层出现一种代码逻辑是先拿到了kv.mu然后再去拿rf.mu的话，
此时肯定无法拿到rf.mu（因为raft层持有rf.mu并阻塞在chan），而此刻kv层如果正在处理前一条log并试图加kv.mu，
那么也无法拿到kv.mu，就会死锁。
解决办法就是kv层不要拿着kv.mu去请求rf.mu，一定要在kv.mu的锁外操作raft，谨记这一点即可。

rf.CheckLogSize函数判断的是此时此刻raft状态机的持久化大小是否超过了限定，
但是实际执行持久化的时候，状态机的日志部分只是针对最新的kv.lastAppliedIndex情况进行截断压缩
换句话说，判断时候的raft日志大小是可能包含apply以外的日志（提交的、未提交的），实际截断时候只从传入的kv.lastAppliedIndex截断

代码中其实是分为主动快照和被动快照两种
主动快照是由kv层调用raft层的TakeSnapshot函数实现的，通过snapshotLoop循环定期发起，各个节点都会自主发起
被动快照是由raft层的Leader节点在appendEntriesLoop函数中发起的，通过心跳包送至各个follower节点，对于follower来说是被动的

为什么要实现两种快照方式？
系统容错性要求每个节点都能独立判断是否需要快照,不完全依赖leader的指令,这样可以提高容错能力。
因为网络抖动或者临时断开时,follower可能会丢失leader发的快照信息,从而自己的日志会超出快照限制而需要自行触发。
系统容错性要求每个节点都能独立判断是否需要快照,不完全依赖leader的指令,这样可以提高容错能力。
所以即使leader已经主动发送快照,follower出于各种不稳定因素考虑,还是需要自己独立地检查并执行快照逻辑, 而不是被动等待leader的快照指令

什么时候向应用层安装快照？（kvStore/seqMap）
rf.installSnapshotToApplication()这个函数负责raft层往应用层安装快照（本质是恢复kvStore和seqMap）
raft.go中在Make和InstallSnapshot这两个函数中调用了installSnapshotToApplication函数
Make函数中调用是为了节点宕机重启考虑，好处是省去了日志重放带来的时间开销，直接快速的恢复宕机前的kvStore和seqMap
InstallSnapshot函数中调用是为了让follower节点快速跟上leader节点的压缩情况以及更新最新的kvStore和seqMap

InstallSnapshot函数中会出现leader快照不如本地长的情况：args.LastIncludedIndex <= rf.lastIncludedIndex
这个情况是因为各个节点的snapshotLoop发起快照的时机不同，可能是leader快照发起的时机比follower快照发起的时机晚，
此时follower节点的lastIncludedIndex可能比leader节点的lastIncludedIndex大，从而导致leader快照不如本地长
并不要总以为leader的任何参数都要领先follower，因为这里涉及的是已经apply的日志且执行快照的时间点不同，所以要考虑这种情况
解决方案就是直接丢弃就行

引入快照和日志压缩后要注意对AppendEntries和appendEntriesLoop函数的改造
主要是辨别什么时候doInstallSnapshot，什么时候doAppendEntries(比较rf.nextIndex[peerId]和rf.lastIncludedIndex)
如果nextIndex[peerId]在leader的snapshot范围内，那么直接走同步snapshot的分支，否则走常规的日志同步分支

AppendEntries中的相关调整
由于快照和日志压缩的原因，AppendEntries的逻辑也要做相应的调整，多了以下2个情况的判别：
if args.PrevLogIndex < rf.lastIncludedIndex {    //1. 如果prevLogIndex在快照内，只能从index=1开始同步了
		reply.ConflictIndex = 1
		return
	} else if args.PrevLogIndex == rf.lastIncludedIndex { //2. prevLogIndex正好等于快照的最后一个log
		if args.PrevLogTerm != rf.lastIncludedTerm { // 冲突了，那么从index=1开始同步吧
			reply.ConflictIndex = 1
			return
		}
	} else { // prevLogIndex在快照之后，那么进一步判定
     ...
