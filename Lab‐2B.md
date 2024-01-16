## 论文笔记
> 个人认为Lab-2b的日志复制部分细节很多，故在此详细记录

![日志复制](https://github.com/NUISTGY/MIT-6.824-Raft/blob/lab-2b/docs/log.png?raw=true)

## Start函数详解

### 调用者
服务端使用Raft的组件(比如kv服务器)会调用这个函数(实验中，由config.go和test_test.go调用进行测试)。也就是客户端的请求会转发到Leader节点,由Leader节点的Start函数处理。

### 处理逻辑
1. Start函数会检查自己是否是Leader。如果不是Leader,直接返回false。
2. 如果是Leader,会为这个命令生成一个新的日志条目,然后启动日志复制流程,将日志条目复制给其他Follower。

### 返回值
Start函数会返回3个值:
1. 命令的索引值index,如果命令被提交,表示在日志中的位置
2. 当前的任期号term  
3. 一个布尔值,表示是否认为自己是Leader

### 在Raft中的作用
1. Start函数实现了Leader接收客户端请求的入口逻辑。
2. 它将客户端的命令转换为日志条目,作为一个新的日志复制过程的开始。
3. Start函数启动了一次新的日志复制,将日志条目复制给其他服务器。
4. 它实现了Raft算法中Leader的核心功能之一。

```go
/![日志复制](https://i0.imgs.ovh/2024/01/16/h7lEd.png)/ Start
// the service using Raft (e.g. a k/v server) wants to start
// agreement on the next command to be appended to Raft's log. if this
// server isn't the leader, returns false. otherwise start the
// agreement and return immediately. there is no guarantee that this
// command will ever be committed to the Raft log, since the leader
// may fail or lose an election. even if the Raft instance has been killed,
// this function should return gracefully.
//
// the first return value is the index that the command will appear at
// if it's ever committed. the second return value is the current
// term. the third return value is true if this server believes it is
// the leader.
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	index := -1
	term := -1
	isLeader := true

	// Your code here (2B).
	rf.mu.Lock()
	defer rf.mu.Unlock()

	//只能往leader上附加日志，其他角色不接受该操作
	if rf.role != ROLE_LEADER {
		return -1, -1, false
	}

	log := LogEntry{
		Command: command,
		Term:    rf.currentTerm,
	}
	rf.log = append(rf.log, log)
	index = len(rf.log)
	term = rf.currentTerm
	rf.persist()

	DPrintf("Leader-Node[%d] add new Command[%d], logIndex[%d] currentTerm[%d]", rf.me, log.Command, index, term)
	return index, term, isLeader
}
```

## electionLoop函数修改
> 此函数内部新增如下内容：nextIndex设置为leader当前最大日志长度+1，matchIndex置为0
```go
	// for lab-2b. 新选举出来的leader要刷新nextIndex和matchIndex
		rf.nextIndex = make([]int, len(rf.peers))
		for i := 0; i < len(rf.peers); i++ {
			rf.nextIndex[i] = len(rf.log) + 1
		}
		rf.matchIndex = make([]int, len(rf.peers))
		for i := 0; i < len(rf.peers); i++ {
			rf.matchIndex[i] = 0
		}
```