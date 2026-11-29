# TaskLoop 目标澄清

设计 v0.1 · [Issue #25](https://github.com/xforce-io/taskloop/issues/25) · 执行方向以用户确认的「#25/#26 通过已有 Rust 公共接口接入，CLI 用于开发与验收，Web 由 Inquiry #52 承接」为基线。验收结果另记。

## 1. 背景

应用提交的 Goal Spec 保存原始意图。目前 Planner 能返回待补充请求或工作计划，但没有随计划锁定的细化方法。已有运行时保护 Goal Spec、信号、检查和产物，可把前者补成可复用的方法。

## 2. 名词解释

沿用[名词表](../glossary.md)的 Goal Spec、Planner、NeedsInput、PlanProposal。下文的目标依据是经检查后随计划锁定的结构化要求。

## 3. 目标与非目标

应用可以从原意取得明确且可评价的要求，把同一版交给规划和评价。目标事实与推断可区分，关键缺项时可补充。保持已有 Rust 入口、CLI 和所有权边界。研究、采购和代码评审的领域标准由应用注册。

## 4. 能力与交互

```mermaid
flowchart LR
    A["提交原意与背景"] --> P{"规划前澄清"}
    P -->|充分| L["目标依据交给计划检查"]
    P -->|关键缺项| W["已有等待与原因"]
    W -->|回答或明确未知| P
    W -->|超期或停止| F["明确未继续"]
    L -->|校验通过| Q["冻结计划与依据"]
    L -->|失败| R["预算内修正或返回限制"]
    Q -->|改变目标| S["通过关联的新 Goal 开始"]
```

宿主通过现有 Goal submit 提交。等待快照显示问题及影响。答复调用 signal 并绑定等待 ID、nonce、版本和幂等键。信息充分时直接继续。消费过的等待不接受新答复。应用经锁定计划及其产物引用显示目标依据，原问题一直可从 Goal Spec 读取。空输入由宿主拒绝。领域 Web 见 [Inquiry #52](https://github.com/xforce-io/inquiry/issues/52)。

## 5. 思路与折衷

Skill 负责判断哪些信息需补充，以及如何写可评价的要求。Schema 检查结构和有界长度。Playbook 声明哪些阶段消费目标依据。现有代码负责权限、等待、限额、锁定与接纳。只在独立检查无法获得其必要事实时补程序接口。例如目前 checker 的上下文缺少已采纳的规划信号。把所有语义固化进 Rust 会降低跨领域复用，单凭提示约定也不能保证补充的真实性。

## 6. 架构

继续在已有 Planner Run 中读取原始问题、宿主注册的输入和已接纳规划信号。缺关键事实用既有 NeedsInput。明确时输出兼容现有提案结构的目标依据，通过节点显式声明的 Constant 端口放入受限的 Literal。Workflow 在模板中为该端口声明 fillable_inputs，Autonomous 只能使用 Profile 授权的能力。结构校验通过后，独立检查同时核对原始输入、真实用户补充和目标依据。覆盖检查由 #26 衔接。提案锁定后，领域方法节点消费该依据并将其作为同版产物传到后续阶段；最终检查读取已接纳产物。检查失败只能在现有时限和修订次数内重试。状态和证据仍由 TaskLoop 保存。

## 7. 模块

- 可复用的 Skill 及 Schema 由 TaskLoop 版本控制，应用注册使用。领域提示和交付标准留在应用。
- 目标依据至少包括受益者、用途、结果和交付物、范围和非目标、约束、完成条件、假设和未知项。每项必需要求有唯一编号与原始输入、已接纳信号或明确推断的来源。未知与不适用可见。
- 验收方法区分“结构可读”和“忠实于原意”。用户身份、信号和派生内容出自不同事实源，Checker 不能从 Planner 自报推断信号真实。

## 8. API 与 CLI

复用 Goal Spec、PlannerResult、GoalSignalRequest、公开 plan/get 与既有 `taskloop goal`。新增方法输入输出按注册版本固定，旧 Profile 不消费此格式。宿主用 `register_goal_clarification` 登记版本化资源，为计划检查显式把 `CHECK_PLANNING_SIGNALS` 加入 `goal_input_fields`。在已有 CheckInput 的 `goal_inputs` 对象中，运行时填入已接受的规划信号，并补充 `planning-signal:<id>` 证据。现有输入 Schema 和未启用的检查请求字节保持兼容。检查者先绑定确切提案，再用 `GoalBasis::validate_origins` 验证编号和引用授权，最后独立检查语义。最终 checker 从绑定目标产物读已锁定的依据。

## 9. 边界

版本和授权由宿主固定，目标依据不允许改写 Goal Spec、权限或预算。等待本身计入已有规划期限。非法补充不触发重新计划。锁定后修改目标走显式新 Goal 并保存父子关系。无权限的调用不获得快照、信号或产物。

## 10. 迁移、兼容和回滚

旧 Profile、计划 JSON、历史检查输入和摘要可读。新方法通过注册版本显式启用。关闭新 Profile 可回滚新提交；已运行实例保持对应注册资源和版本。结构变化须检查恢复和序列化兼容。

## 11. 测试计划

| ID | 前置及入口 | 可观察结果 | 执行与证据 |
|---|---|---|---|
| S1.A1 | 注册方法，分别通过既有 Goal CLI 或 Rust 提交充分的两类意图 | 得到七类内容，每项要求可追溯，原始输入未改；无多余确认 | Integration 核对产物和锁定摘要；E2E 真实模型独立核对含义 |
| S2.A1 | 提交歧义意图，从等待快照分别补充、声明未知或保持不答 | 问题说明实际影响；补齐后继续，关键仍未知时等待到限，未回复不当作同意 | E2E 记录等待、合法回答、超时及重复回答 |
| S3.A1 | 从规划前补充走到锁定，之后请求改变目标 | 前序原话与信号可核对，计划与评价采用同一版，锁定后只显式派生 | Integration 核对幂等、历史查询、信号与版本绑定 |
| S4.A1 | 宿主替换领域方法，保留 Goal 接口 | 既有机制、方法资源及硬性约束各有归属；每项核心补丁有必要性证据 | Integration 验证同一调用契约，独立审查四类载体取舍 |
| S5.A1 | 固定版本、预算、两类真实入口及四类反例 | 研究与非研究各一条真实路径，歧义、隐含假设、未回答、锁后改目标均有结果 | E2E 保留原始答复、产物、信号和独立验证；模拟无法证明模型能力 |

以上为必需。使用[编排](../../.agents/skills/verify-taskloop/features/06-goal-dag.md)和[应用集成](../../.agents/skills/verify-taskloop/features/08-application-integration.md)验证地图。

## 12. 开放问题

首次验证以已有文档评审 CLI 样例和 Inquiry 为两个领域。方法参数、冻结时间及证据分发在实际 Profile 上定版。当前方案依赖 Profile 中能声明显示和校验目标依据的端口，基线已有 Constant 和 fillable_inputs 支持。

## 13. 关联

[TaskLoop #10](https://github.com/xforce-io/taskloop/issues/10) · [TaskLoop #26](https://github.com/xforce-io/taskloop/issues/26) · [Inquiry #52](https://github.com/xforce-io/inquiry/issues/52)
