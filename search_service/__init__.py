"""知识门户搜索服务。

模块划分：
- db:     SQLite 连接、表结构、修订/授权/会话/清除标记的持久化
- clock:  可控时钟（测试用手动推进）
- indexing: 子串计数、标签过滤、trigram 候选、排序
- sessions: 搜索会话（快照候选、游标、补页、GC）
- purge:  在读租约与清除协调（首字节语义）
- packages: 发布包（提交、审阅、整包上线、按字段撤回）
- training: 培训课程、签收与资格核发（受限资料的读权门槛）
- app:    FastAPI 工厂与流式响应
"""

__all__ = ["__version__"]
__version__ = "1.0.0"
