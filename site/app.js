(function () {
  'use strict';

  /* ------------------------------------------------------------------------
   * 1. Theme Toggle
   * ------------------------------------------------------------------------ */
  const root = document.documentElement;
  const themeToggle = document.getElementById('themeToggle');
  const iconSun = document.getElementById('themeIconSun');
  const iconMoon = document.getElementById('themeIconMoon');

  function syncThemeIcons() {
    const isDark = root.getAttribute('data-theme') === 'dark';
    iconSun.style.display = isDark ? 'block' : 'none';
    iconMoon.style.display = isDark ? 'none' : 'block';
  }

  syncThemeIcons();

  themeToggle.addEventListener('click', () => {
    const nextDark = root.getAttribute('data-theme') !== 'dark';
    if (nextDark) {
      root.setAttribute('data-theme', 'dark');
      localStorage.setItem('simple-seata-theme', 'dark');
    } else {
      root.removeAttribute('data-theme');
      localStorage.setItem('simple-seata-theme', 'light');
    }
    syncThemeIcons();
  });

  /* ------------------------------------------------------------------------
   * 1b. Mobile Navigation Menu
   * ------------------------------------------------------------------------ */
  const menuToggle = document.getElementById('menuToggle');
  const mobileMenu = document.getElementById('mobileMenu');
  const menuIconOpen = document.getElementById('menuIconOpen');
  const menuIconClose = document.getElementById('menuIconClose');

  function setMobileMenu(open) {
    if (!menuToggle || !mobileMenu) return;
    mobileMenu.hidden = !open;
    menuToggle.setAttribute('aria-expanded', open ? 'true' : 'false');
    menuToggle.setAttribute('aria-label', open ? '收起导航菜单' : '展开导航菜单');
    if (menuIconOpen && menuIconClose) {
      menuIconOpen.style.display = open ? 'none' : 'block';
      menuIconClose.style.display = open ? 'block' : 'none';
    }
  }

  if (menuToggle && mobileMenu) {
    menuToggle.addEventListener('click', (e) => {
      e.stopPropagation();
      setMobileMenu(mobileMenu.hidden);
    });

    mobileMenu.querySelectorAll('a').forEach((link) => {
      link.addEventListener('click', () => setMobileMenu(false));
    });

    document.addEventListener('click', (e) => {
      if (!mobileMenu.hidden && !mobileMenu.contains(e.target) && !menuToggle.contains(e.target)) {
        setMobileMenu(false);
      }
    });

    document.addEventListener('keydown', (e) => {
      if (e.key === 'Escape' && !mobileMenu.hidden) {
        setMobileMenu(false);
      }
    });

    window.addEventListener('resize', () => {
      if (window.innerWidth > 820 && !mobileMenu.hidden) {
        setMobileMenu(false);
      }
    });
  }

  /* ------------------------------------------------------------------------
   * 2. Interactive AT Mode Walkthrough
   * ------------------------------------------------------------------------ */
  const atStages = {
    phase1: {
      steps: [
        {
          title: '解析 SQL 与抓取前镜像 (Before Image)',
          desc: 'ConnectionProxy 拦截 UPDATE 语句，经由 Druid AST 解析主键与表元数据，先查询记录当前值。',
          code: 'SQLVisitorFactory -> UpdateExecutor.beforeImage()'
        },
        {
          title: '执行业务 SQL 并抓取后镜像 (After Image)',
          desc: '执行实际库存扣减（count: 100 → 98），再次按主键查询变更后的记录作为后镜像。',
          code: 'UpdateExecutor.afterImage()'
        },
        {
          title: '注册分支申请全局锁 & 原子写入 undo_log',
          desc: 'commit() 前向 TC 注册分支并获取全局行锁，随后将前后镜像写入 undo_log，与业务数据在同一本地事务中一起提交。',
          code: 'ConnectionProxy.commit() -> UndoLogManager.flushUndoLogs()'
        }
      ],
      dbStatus: { text: '已提交 · 释放本地锁', cls: 'tag-ok' },
      dbRow: { id: 1, code: 'C001', count: '98  (原值 100)' },
      undoStatus: { text: '已随业务原子落库', cls: 'tag-ok' },
      undoJson: `{
  "branchId": 3001928371,
  "tableName": "storage_tbl",
  "beforeImage": { "id": 1, "count": 100 },
  "afterImage":  { "id": 1, "count": 98 }
}`,
      note: '核心优势：一阶段本地事务即刻提交并释放数据库行锁，并发能力远高于传统 XA 两阶段提交。'
    },
    commit: {
      steps: [
        {
          title: 'TC 收到全局提交指令，释放全局行锁',
          desc: 'TM 确认所有分支一阶段均成功后发起 GlobalCommit，TC 立即将全局状态转为 AsyncCommitting 并释放全局锁。',
          code: 'DefaultCoordinator.doGlobalCommit()'
        },
        {
          title: 'RM 收到 BranchCommitRequest，入队异步清理',
          desc: '业务数据早在一阶段已落库，RM 只需把清理任务压入 AsyncWorker 队列并立即回复成功。',
          code: 'AsyncWorker.branchCommit()'
        },
        {
          title: '后台批量删除 undo_log 记录',
          desc: '定时线程聚合多条分支 ID，通过单条批量 DELETE 清理历史回滚日志，几乎零业务开销。',
          code: 'UndoLogManager.batchDeleteUndoLog()'
        }
      ],
      dbStatus: { text: '最终一致 · 提交完成', cls: 'tag-ok' },
      dbRow: { id: 1, code: 'C001', count: '98' },
      undoStatus: { text: '已异步批量清理', cls: 'tag-ok' },
      undoJson: `// AsyncWorker 定时执行：
DELETE FROM undo_log
 WHERE xid = '127.0.0.1:8091:20481001'
   AND branch_id IN (3001928371);

// 0 rows remaining`,
      note: '在绝大多数正常提交路径下，二阶段不需要再触碰业务表，极大提升系统吞吐。'
    },
    rollback: {
      steps: [
        {
          title: '业务异常触发全局回滚',
          desc: '假设账户余额不足抛出异常，TM 向 TC 发起 GlobalRollback，TC 依次通知所有已注册分支执行回滚。',
          code: 'TransactionalTemplate -> DefaultCoordinator.doGlobalRollback()'
        },
        {
          title: '读取 undo_log 并校验当前记录',
          desc: 'RM 使用 FOR UPDATE 锁定对应 undo_log，校验数据库当前值是否与 afterImage 一致（count == 98）。',
          code: 'UndoLogManager.undo() -> AbstractUndoExecutor.dataValidationAndGoOn()'
        },
        {
          title: '生成反向补偿 SQL 并还原数据',
          desc: '校验通过后，基于 beforeImage 自动拼装反向 UPDATE 语句还原数据，删除 undo_log 后提交本地事务。',
          code: 'UPDATE storage_tbl SET count = 100 WHERE id = 1'
        }
      ],
      dbStatus: { text: '已反向补偿还原', cls: 'tag-warn' },
      dbRow: { id: 1, code: 'C001', count: '100  (已从 98 还原)' },
      undoStatus: { text: '补偿后已删除', cls: 'tag-warn' },
      undoJson: `// 自动生成的反向补偿 SQL：
UPDATE storage_tbl
   SET count = 100
 WHERE id = 1;

// 同事务删除 undo_log 并释放全局锁`,
      note: '反向补偿规则：INSERT 逆向为 DELETE，DELETE 逆向为 INSERT，UPDATE 逆向还原为 beforeImage 旧值。'
    },
    dirty: {
      steps: [
        {
          title: '外部非托管事务偷偷修改了同一行数据',
          desc: '在全局事务回滚前，有绕过 Seata 的 SQL 直接把 storage_tbl.count 从 98 改为了 50。',
          code: 'External SQL: UPDATE storage_tbl SET count = 50 WHERE id = 1'
        },
        {
          title: '回滚前触发 AfterImage 差异比对',
          desc: 'RM 执行补偿前对比数据库当前快照（50）与 undo_log 中的 afterImage（98），发现数据已被篡改！',
          code: 'DataCompareUtils.isRecordsEquals(afterImage, currentImage) == false'
        },
        {
          title: '拒绝盲目覆盖，上报脏写异常',
          desc: 'RM 立即中止回滚并抛出 SQLUndoDirtyException，避免把外部合法修改冲掉，通知 TC 保留现场并重试或人工介入。',
          code: 'throw new SQLUndoDirtyException("Has dirty records when undo.")'
        }
      ],
      dbStatus: { text: '检测到脏写 · 拒绝覆盖', cls: 'tag-danger' },
      dbRow: { id: 1, code: 'C001', count: '50  (≠ afterImage: 98)' },
      undoStatus: { text: '保留日志待人工核查', cls: 'tag-danger' },
      undoJson: `{
  "status": "DIRTY_WRITE_DETECTED",
  "expectedAfterImage": { "count": 98 },
  "actualCurrentImage": { "count": 50 },
  "action": "Abort undo & alert TC"
}`,
      note: '两道防线：全局行锁防止全局事务间并发冲突；后镜像校验防止外部非托管 SQL 导致的脏写覆盖。'
    }
  };

  const stageTabs = document.querySelectorAll('.stage-tab');
  const atStepsList = document.getElementById('atStepsList');
  const dbStatusTag = document.getElementById('dbStatusTag');
  const dbTableBody = document.getElementById('dbTableBody');
  const undoStatusTag = document.getElementById('undoStatusTag');
  const undoJsonBox = document.getElementById('undoJsonBox');
  const atStageNote = document.getElementById('atStageNote');

  function renderAtStage(key) {
    const data = atStages[key];
    if (!data) return;

    atStepsList.innerHTML = data.steps
      .map(
        (step, idx) => `
        <li class="at-step-item">
          <span class="at-step-badge">${idx + 1}</span>
          <div class="at-step-content">
            <h4>${step.title}</h4>
            <p>${step.desc}</p>
            <span class="at-step-code">${step.code}</span>
          </div>
        </li>`
      )
      .join('');

    dbStatusTag.textContent = data.dbStatus.text;
    dbStatusTag.className = 'snapshot-tag ' + data.dbStatus.cls;

    dbTableBody.innerHTML = `
      <tr>
        <td>${data.dbRow.id}</td>
        <td>${data.dbRow.code}</td>
        <td><strong>${data.dbRow.count}</strong></td>
      </tr>`;

    undoStatusTag.textContent = data.undoStatus.text;
    undoStatusTag.className = 'snapshot-tag ' + data.undoStatus.cls;
    undoJsonBox.textContent = data.undoJson;
    atStageNote.textContent = data.note;
  }

  stageTabs.forEach((btn) => {
    btn.addEventListener('click', () => {
      stageTabs.forEach((b) => {
        b.classList.remove('active');
        b.setAttribute('aria-selected', 'false');
      });
      btn.classList.add('active');
      btn.setAttribute('aria-selected', 'true');
      renderAtStage(btn.dataset.stage);
    });
  });

  renderAtStage('phase1');

  /* ------------------------------------------------------------------------
   * 3. Binary Protocol Frame Inspector
   * ------------------------------------------------------------------------ */
  const protocolSegments = {
    magic: {
      title: 'Magic 魔数校验 (0xdada)',
      desc: '固定 2 字节魔数 0xdada，用于在 Netty 拆包解码阶段第一时间识别合法的 Simple-Seata 协议帧，过滤非法数据流。',
      meta: [
        ['字节偏移', 'Byte 0 ~ 1'],
        ['字段长度', '2 Bytes (short)'],
        ['固定值', '0xdada'],
        ['处理类', 'MessageCodecHandler']
      ]
    },
    flag: {
      title: 'Flag 控制标志位',
      desc: '2 字节位掩码，紧凑标记报文方向与语义：0x80 表示 Request、0x40 表示 Async 异步、0x20 表示 Heartbeat 心跳、0x10 表示编解码器标识。',
      meta: [
        ['字节偏移', 'Byte 2 ~ 3'],
        ['字段长度', '2 Bytes'],
        ['常用掩码', '0x80 / 0x40 / 0x20 / 0x10'],
        ['用途', '请求/响应/心跳路由']
      ]
    },
    type: {
      title: 'TypeCode 消息类型编码',
      desc: '区分具体的分布式事务指令类型，例如全局开启 (TYPE_GLOBAL_BEGIN)、分支提交 (TYPE_BRANCH_COMMIT) 或批量合并包 (TYPE_SEATA_MERGE)；心跳帧为 0。',
      meta: [
        ['字节偏移', 'Byte 4 ~ 5'],
        ['字段长度', '2 Bytes (short)'],
        ['心跳帧值', '0'],
        ['枚举位置', 'AbstractMessage']
      ]
    },
    msgid: {
      title: 'Message ID 全局递增序列号',
      desc: '8 字节长整型唯一标识，用于在 Netty 全双工异步通信中将服务端响应精确匹配回对应的等待中 MessageFuture。',
      meta: [
        ['字节偏移', 'Byte 6 ~ 13'],
        ['字段长度', '8 Bytes (long)'],
        ['头部总长', '2+2+2+8 = 14 Bytes'],
        ['关联类', 'MessageFuture']
      ]
    },
    body: {
      title: 'Body Content 变长业务负载',
      desc: '紧跟 14 字节定长头之后的具体消息体，由各具体消息的 MessageCodec 自行编码长度与字段（如 XID、ResourceId、LockKeys 等）；心跳包无 Body。',
      meta: [
        ['字节偏移', 'Byte 14+'],
        ['字段长度', 'Variable (变长)'],
        ['合并优化', 'MergedWrapMessage'],
        ['心跳负载', '0 Bytes (空)']
      ]
    }
  };

  const segButtons = document.querySelectorAll('.frame-segment');
  const segTitle = document.getElementById('segTitle');
  const segDesc = document.getElementById('segDesc');
  const segMeta = document.getElementById('segMeta');

  function renderSegment(key) {
    const info = protocolSegments[key];
    if (!info) return;
    segTitle.textContent = info.title;
    segDesc.textContent = info.desc;
    segMeta.innerHTML = info.meta
      .map(
        ([label, val]) => `
        <div class="frame-meta-row">
          <span>${label}</span>
          <span>${val}</span>
        </div>`
      )
      .join('');
  }

  segButtons.forEach((btn) => {
    btn.addEventListener('click', () => {
      segButtons.forEach((b) => b.classList.remove('active'));
      btn.classList.add('active');
      renderSegment(btn.dataset.seg);
    });
  });

  renderSegment('magic');

  /* ------------------------------------------------------------------------
   * 4. Code Snippets Tabs & Copy Button
   * ------------------------------------------------------------------------ */
  const snippets = {
    demo: `# 1. 克隆项目并编译安装示例模块
git clone https://github.com/fengstack/simple-seata.git
cd simple-seata
mvn -pl seata-examples -am install -DskipTests

# 2. 构建运行时 Classpath 并启动可观测演示
mvn -pl seata-examples dependency:build-classpath -Dmdep.outputFile=/tmp/cp.txt -DincludeScope=runtime
java -cp "seata-examples/target/classes:$(cat /tmp/cp.txt)" io.spring2go.seata.examples.DemoApp`,
    test: `# 运行全链路端到端自动化测试（零外部依赖，内置 H2 与 EmbeddedTC）
# 覆盖场景：二阶段提交 / 反向补偿回滚 / 全局行锁冲突 / 脏写检测
mvn test -pl seata-examples -Dtest=EndToEndIntegrationTest`,
    proxy: `// 1. 使用 DataSourceProxy 包装真实物理数据源
DruidDataSource druidDataSource = new DruidDataSource();
druidDataSource.setUrl("jdbc:mysql://127.0.0.1:3306/db_order?useUnicode=true");
DataSourceProxy dataSourceProxy = new DataSourceProxy(druidDataSource);

// 2. 绑定全局事务 XID，执行业务 SQL 并提交
RootContext.bind("192.168.1.100:8091:98234723947");
try (Connection conn = dataSourceProxy.getConnection()) {
    PreparedStatement ps = conn.prepareStatement("UPDATE t_order SET status = ? WHERE id = ?");
    ps.setString(1, "PAID");
    ps.setLong(2, 1001L);
    ps.executeUpdate();
    conn.commit(); // 自动捕获前后镜像、写入 undo_log 并上报分支
} finally {
    RootContext.unbind();
}`
  };

  const codeTabs = document.querySelectorAll('.code-tab');
  const codeDisplay = document.getElementById('codeDisplay');
  const copyBtn = document.getElementById('copyBtn');
  const copyBtnText = document.getElementById('copyBtnText');
  let activeSnippetKey = 'demo';

  function renderSnippet(key) {
    activeSnippetKey = key;
    codeDisplay.textContent = snippets[key];
  }

  codeTabs.forEach((tab) => {
    tab.addEventListener('click', () => {
      codeTabs.forEach((t) => t.classList.remove('active'));
      tab.classList.add('active');
      renderSnippet(tab.dataset.snippet);
    });
  });

  renderSnippet('demo');

  copyBtn.addEventListener('click', async () => {
    const text = snippets[activeSnippetKey];
    try {
      if (navigator.clipboard && window.isSecureContext) {
        await navigator.clipboard.writeText(text);
      } else {
        const area = document.createElement('textarea');
        area.value = text;
        area.style.position = 'fixed';
        area.style.opacity = '0';
        document.body.appendChild(area);
        area.select();
        document.execCommand('copy');
        document.body.removeChild(area);
      }
      copyBtn.classList.add('copied');
      copyBtnText.textContent = '已复制';
      setTimeout(() => {
        copyBtn.classList.remove('copied');
        copyBtnText.textContent = '复制代码';
      }, 1800);
    } catch (_) {
      copyBtnText.textContent = '复制失败';
      setTimeout(() => {
        copyBtnText.textContent = '复制代码';
      }, 1800);
    }
  });

  /* ------------------------------------------------------------------------
   * 5. Active Navigation Highlight on Scroll
   * ------------------------------------------------------------------------ */
  const navLinks = document.querySelectorAll('.nav-links a, .mobile-menu-inner a');
  const desktopNavLinks = document.querySelectorAll('.nav-links a');
  const sections = Array.from(desktopNavLinks)
    .map((link) => document.querySelector(link.getAttribute('href')))
    .filter(Boolean);

  if ('IntersectionObserver' in window && sections.length) {
    const observer = new IntersectionObserver(
      (entries) => {
        entries.forEach((entry) => {
          if (entry.isIntersecting) {
            const id = '#' + entry.target.id;
            navLinks.forEach((link) => {
              link.classList.toggle('active', link.getAttribute('href') === id);
            });
          }
        });
      },
      { rootMargin: '-30% 0px -55% 0px' }
    );
    sections.forEach((sec) => observer.observe(sec));
  }
})();
