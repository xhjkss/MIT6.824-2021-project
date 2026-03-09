# MIT 6.824 项目复习文档

> 导航：当前总目录 | [核心入口](core/README.md) | [扩展入口](extra/README.md)

这组文档按 Lab 拆开整理，目标是两件事：

- 用较短篇幅快速回顾每个 Lab 到底完成了什么
- 直接基于当前仓库实现讲清关键结构、关键方法、关键案例

## 文档目录（按用途分组）

### 快速入口

- [核心版入口](core/README.md)
- [扩展版入口](extra/README.md)
- [面试最短路径](core/interview-fasttrack.md)

### 一、核心复习材料

- [Lab1：MapReduce](core/lab1-mapreduce.md)
- [Lab2：Raft](core/lab2-raft.md)
- [Lab3：KV + Raft](core/lab3-kvraft.md)
- [Lab4：ShardKV](core/lab4-shardkv.md)
- [知识点索引版](core/index.md)

### 二、简历材料

- [最终简历项目条目版](core/resume-final.md)
- [项目简历写法（按 Lab 拆分）](extra/resume-by-lab.md)

### 三、面试材料

- [面试最短路径](core/interview-fasttrack.md)
- [一页纸面试话术版](core/interview-onepage.md)
- [项目面试高频问答（精简版）](core/interview-qa.md)
- [项目主讲稿终稿](extra/interview-master.md)
- [模拟面试版：项目问答脚本](extra/mock-interview.md)
- [项目面试口述稿（按 Lab 拆分）](extra/interview-by-lab.md)

## 阅读建议

- 先看每篇文档开头的“一句话介绍”和“口述版”
- 再看“基于当前实现的关键结构/方法”
- 最后看“小案例”，把流程在脑子里串起来

## 推荐阅读顺序

### 路线 A：第一次系统回顾

1. [Lab1：MapReduce](core/lab1-mapreduce.md)
2. [Lab2：Raft](core/lab2-raft.md)
3. [Lab3：KV + Raft](core/lab3-kvraft.md)
4. [Lab4：ShardKV](core/lab4-shardkv.md)
5. [知识点索引版](core/index.md)

适合场景：重新把项目从头串起来，建立完整主线。

### 路线 B：准备面试

1. [面试最短路径](core/interview-fasttrack.md)
2. [最终简历项目条目版](core/resume-final.md)
3. [一页纸面试话术版](core/interview-onepage.md)
4. [项目主讲稿终稿](extra/interview-master.md)
5. [项目面试高频问答（精简版）](core/interview-qa.md)
6. [模拟面试版：项目问答脚本](extra/mock-interview.md)
7. 不熟的点再回查 [知识点索引版](core/index.md)

适合场景：已经大致会讲，但需要把表达压缩成简历、口述和问答。

### 路线 C：最后 30 分钟冲刺

1. [面试最短路径](core/interview-fasttrack.md)
2. [最终简历项目条目版](core/resume-final.md)
3. [一页纸面试话术版](core/interview-onepage.md)
4. [项目面试高频问答（精简版）](core/interview-qa.md)

适合场景：临近面试，只保留最短材料。

## 冗余度与精简建议

这套文档已经比较完整，但存在几组“功能接近”的材料。为了后续维护更轻，建议按“主文档 + 参考文档”的方式保留。

### 1. 简历文档

- 主保留：[最终简历项目条目版](core/resume-final.md)
- 参考保留：[项目简历写法（按 Lab 拆分）](extra/resume-by-lab.md)

原因：

- `最终简历项目条目版` 已经足够直接，可直接复制到简历
- `项目简历写法（按 Lab 拆分）` 更像素材库，适合后续改写

### 2. 面试口述文档

- 主保留：[面试最短路径](core/interview-fasttrack.md)
- 主保留：[一页纸面试话术版](core/interview-onepage.md)
- 主保留：[项目主讲稿终稿](extra/interview-master.md)
- 参考保留：[项目面试口述稿（按 Lab 拆分）](extra/interview-by-lab.md)

原因：

- `一页纸面试话术版` 适合最后冲刺
- `项目主讲稿终稿` 适合完整项目陈述
- `项目面试口述稿（按 Lab 拆分）` 更像分 Lab 备稿，作用和主讲稿有一定重叠，可作为备用素材

### 3. 面试问答文档

- 主保留：[项目面试高频问答（精简版）](core/interview-qa.md)
- 参考保留：[模拟面试版：项目问答脚本](extra/mock-interview.md)

原因：

- `高频问答` 更适合快速记忆
- `模拟面试版` 更适合顺着演练一遍

## 如果只保留 8 份，推荐保留

1. [README](README.md)
2. [Lab1：MapReduce](core/lab1-mapreduce.md)
3. [Lab2：Raft](core/lab2-raft.md)
4. [Lab3：KV + Raft](core/lab3-kvraft.md)
5. [Lab4：ShardKV](core/lab4-shardkv.md)
6. [知识点索引版](core/index.md)
7. [面试最短路径](core/interview-fasttrack.md)
8. [最终简历项目条目版](core/resume-final.md)

其余文档可继续保留，但定位成“扩展材料”更合适。

## 这套项目的主线

```mermaid
flowchart LR
    A[Lab1<br/>MapReduce 调度与容错] --> B[Lab2<br/>Raft 共识与日志复制]
    B --> C[Lab3<br/>KV 服务接入 Raft]
    C --> D[Lab4<br/>ShardKV 分片与迁移]

    classDef lab1 fill:#E3F2FD,stroke:#1E88E5,color:#0D47A1,stroke-width:2px;
    classDef lab2 fill:#E8F5E9,stroke:#43A047,color:#1B5E20,stroke-width:2px;
    classDef lab3 fill:#FFF3E0,stroke:#FB8C00,color:#E65100,stroke-width:2px;
    classDef lab4 fill:#F3E5F5,stroke:#8E24AA,color:#4A148C,stroke-width:2px;

    class A lab1;
    class B lab2;
    class C lab3;
    class D lab4;
```

一句话概括：这套实验是从“分布式任务调度”一路做到“可分片、可迁移、强一致的分布式 KV 系统”。
