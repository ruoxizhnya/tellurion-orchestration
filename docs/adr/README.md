# ADR — tellurion-orchestration 的决策记录

> 只记**本仓**的决策。跨仓/全局决策在 `tellurion:docs/design/qt-decoupling/project-engineering-file.md`，
> 不要在这里抄一遍（双写必然漂移）。
> 与 ODR 的分工见 [`../odr/README.md`](../odr/README.md)。

## 什么时候写一条

1. 做了一个**以后会被问「为什么」**的选择（依赖方向、分层、命名、存储形态）；
2. 推翻 / 替换了本仓既有决策（**新增一条**并注明替代哪条，不删旧的）；
3. 接受了一个已知代价（写清代价，否则半年后没人知道这是有意为之）。

不写：实现细节、临时 workaround、一次性调试结论。

## 编号与命名

`NNNN-kebab-title.md`，四位递增。`0000-template.md` 是模板，不编号。

## 索引

| 编号 | 标题 | 状态 |
|---|---|---|
| [0001](0001-只派活不裁决.md) | 只派活不裁决 | 已裁决 |
| [0002](0002-replay-and-correlation-evidence.md) | 重放与相关性证据：只搬运坐标，不解释结论 | 已裁决 |
| [0003](0003-grid-budget-and-result-reuse.md) | 网格搜索的预算与结果复用：身份完整、指纹一致、口径由调用方声明 | 已裁决 |
| [0004](0004-shadow-lane-isolation.md) | 影子任务的车道隔离：保留优先级、不挂父、不占主深度 | 已裁决 |
| [0005](0005-skill-host-execution.md) | 技能宿主执行：独立车道、只经 core API、锁定参数原字节下发 | 已裁决 |
| [0006](0006-skill-schedule-triggers.md) | 技能自动触发：先调度（窗口 + 幂等键），事件触发挂起 | 已裁决 |
