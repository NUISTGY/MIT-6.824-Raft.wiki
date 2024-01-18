> Lab-2C考察持久化的实现，按框架代码的逻辑最终实现的是持久化到内存，核心代码已经有了，只需要定义两个函数然后在合适位置调用即可。

## 持久化和读取代码

```go
// save Raft's persistent state to stable storage,
// where it can later be retrieved after a crash and restart.
// see paper's Figure 2 for a description of what should be persistent.
func (rf *Raft) persist() {
	// Your code here (2C).
	// 不用加锁，外层逻辑会锁
	w := new(bytes.Buffer)
	e := labgob.NewEncoder(w)
	e.Encode(rf.currentTerm)
	e.Encode(rf.votedFor)
	e.Encode(rf.log)
	data := w.Bytes()
	DPrintf("RaftNode[%d] persist starts, currentTerm[%d] voteFor[%d] log[%v]", rf.me, rf.currentTerm, rf.votedFor, rf.log)
	rf.persister.SaveRaftState(data)
}

// restore previously persisted state.
func (rf *Raft) readPersist(data []byte) {
	if data == nil || len(data) < 1 { // bootstrap without any state?
		return
	}
	// Your code here (2C).
	r := bytes.NewBuffer(data)
	d := labgob.NewDecoder(r)
	rf.mu.Lock()
	defer rf.mu.Unlock()
	d.Decode(&rf.currentTerm)
	d.Decode(&rf.votedFor)
	d.Decode(&rf.log)
}
```

**说明：**

- 按论文要求，当currentTerm、voteFor、log[]发生更新后，调用persister()将它们持久化下来
- 核心是通过persister结构体来实现的，框架中已给出：`persister.go`，本质是通过persister结构体以及相关方法存储在内存中

## 回退优化（重点）
> 在执行 go test -run TestFigure8Unreliable2C 这个案例时候过不了，分析是日志同步协调太慢，导致单测超时失败，这个Case通过制造网络分区产生了2个leader，然后不> 断的向2个leader都写入日志，导致产生了2个很长的歧义链。当网络分区恢复后，2个歧义链之间日志同步过程，会因为不断的prevLogTerm冲突导致nextIndex不断回退，因为每次只> 回退1位，进而耗时非常长。需要对log复制逻辑进行优化。