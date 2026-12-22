# -*- coding: utf-8 -*-
"""单文件Trip监控；双击启动。数据库只读，连接信息由本地配置提供；发布前确认业务授权。"""
import os, sys, subprocess, socket, time, threading, webbrowser, traceback
from pathlib import Path
# Local configuration: environment variables take precedence over an ignored JSON file.
import json
_config_path = Path(__file__).resolve().with_name('local_config.json')
_local_config = json.loads(_config_path.read_text(encoding='utf-8')) if _config_path.exists() else {}
if not isinstance(_local_config, dict):
    raise ValueError('local_config.json must contain a JSON object')
DSN = str(os.environ.get('TRIP_DB_DSN', _local_config.get('TRIP_DB_DSN', '')))
DB_USER = str(os.environ.get('TRIP_DB_USER', _local_config.get('TRIP_DB_USER', '')))
DB_PASSWORD = str(os.environ.get('TRIP_DB_PASSWORD', _local_config.get('TRIP_DB_PASSWORD', '')))
SQL = "/* Trip现场监控：只读。绑定参数见末尾说明；一个trip/package一行。\n订单日期窗口仅筛选Trip，随后获取其全部包裹，防止45分钟指标分母缺失。\n订单应交日期直接指定起止日，止日包含整天。日志固定严格晚于起日前一天零点，且不晚于本次数据库业务时刻。\n沿用附件的SYSDATE+8/24约定，通过clock_offset可改为0。\nexecution_stage由package_status映射；16/46日志用于时间和员工定位。\nloading_user NULL = 全部40日志；填写L79CRANE = 附件原口径。\n*/\nWITH clock AS (SELECT SYSDATE+:clock_offset/24 now_date FROM dual),\nselected_trips AS (\n SELECT /*+ MATERIALIZE */ a.shortr08 trip_id,a.oppdate plan_to_date,a.routeno,a.tripno,\n a.regdate trip_create_date,a.tripstat trip_status,a.statdate trip_status_date\n FROM ast085.ASTRO_VIEW_CNT_R08T1 a CROSS JOIN clock n\n WHERE a.shortr08>0 AND a.routeno LIKE :route\n AND EXISTS (SELECT 1 FROM ast085.ASTRO_VIEW_CNT_O40T2 b\n JOIN ast085.ASTRO_VIEW_CNT_O06T1 c ON c.shorto06=b.shorto06\n WHERE b.shortr08=a.shortr08 AND c.deldate>=TO_DATE(:order_date_start,'YYYY-MM-DD')\n AND c.deldate<TO_DATE(:order_date_end,'YYYY-MM-DD')+1)\n), base AS (\n SELECT /*+ MATERIALIZE */ t.trip_id,t.plan_to_date,t.routeno,t.tripno,t.trip_create_date,\n t.trip_status,t.trip_status_date,b.ecarrno package_id,\n MAX(b.stato40) package_status,MAX(b.upddate) package_status_date,\n MIN(c.deldate) order_should_dispatch_date\n FROM selected_trips t JOIN ast085.ASTRO_VIEW_CNT_O40T2 b ON b.shortr08=t.trip_id\n LEFT JOIN ast085.ASTRO_VIEW_CNT_O06T1 c ON c.shorto06=b.shorto06\n WHERE b.ecarrno IS NOT NULL\n GROUP BY t.trip_id,t.plan_to_date,t.routeno,t.tripno,t.trip_create_date,\n t.trip_status,t.trip_status_date,b.ecarrno\n), logs AS (\n SELECT /*+ MATERIALIZE LEADING(b) USE_NL(l) */ b.trip_id,l.ecarrno package_id,l.pickrno trolley_id,l.logguser,\n l.datreg,l.l16seqno,l.l16lcode\n FROM (SELECT trip_id,package_id,MIN(trip_create_date) trip_create_date FROM base\n GROUP BY trip_id,package_id) b\n JOIN ast085.l16t3 l ON l.ecarrno=b.package_id AND l.datreg>=b.trip_create_date\n AND l.datreg>TO_DATE(:order_date_start,'YYYY-MM-DD')-1\n AND l.datreg<=SYSDATE+:clock_offset/24\n WHERE l.l16lcode IN (16,46,40)\n), pick_rank AS (\n SELECT l.*,ROW_NUMBER() OVER(PARTITION BY trip_id,package_id ORDER BY datreg DESC,l16seqno DESC) rn\n FROM logs l WHERE l16lcode=16\n), pack_rank AS (\n SELECT l.*,ROW_NUMBER() OVER(PARTITION BY trip_id,package_id ORDER BY datreg DESC,l16seqno DESC) rn\n FROM logs l WHERE l16lcode=46\n), events AS (\n SELECT trip_id,package_id,\n MIN(CASE WHEN l16lcode=16 THEN datreg END) picking_date,\n MIN(CASE WHEN l16lcode=46 THEN datreg END) packing_date,\n MIN(CASE WHEN l16lcode=40 AND (:loading_user IS NULL OR logguser=:loading_user) THEN datreg END) loading_date,\n MAX(CASE WHEN l16lcode=40 AND (:loading_user IS NULL OR logguser=:loading_user) THEN datreg END) last_loading_date\n FROM logs GROUP BY trip_id,package_id\n), trolley_owners AS (\n SELECT trip_id,trolley_id,COUNT(DISTINCT logguser) picker_count,MIN(logguser) inferred_picker\n FROM pick_rank WHERE rn=1 AND trolley_id IS NOT NULL GROUP BY trip_id,trolley_id\n), content AS (\n SELECT a.shortr08 trip_id,a.ecarrno package_id,\n SUM(CASE WHEN c.pmha IN ('26PF','24PF') THEN 1 ELSE 0 END) flat_count,\n COUNT(c.shortl62) line_count\n FROM ast085.ASTRO_VIEW_CNT_O40T2 a\n JOIN selected_trips t ON t.trip_id=a.shortr08\n LEFT JOIN ast085.ASTRO_VIEW_CNT_O42T2 b ON b.ocarrno=a.ocarrno\n LEFT JOIN ast085.ASTRO_VIEW_CNT_l62t1 c ON c.shortl62=b.shortl62\n GROUP BY a.shortr08,a.ecarrno\n), details AS (\n SELECT b.*,e.picking_date,e.packing_date,e.loading_date,e.last_loading_date,\n p.trolley_id,p.logguser picker,k.logguser packer,\n CASE WHEN p.logguser IS NOT NULL THEN p.logguser\n WHEN o.picker_count=1 THEN o.inferred_picker END effective_picker,\n CASE WHEN p.logguser IS NOT NULL THEN '日志确认'\n WHEN o.picker_count=1 THEN '同Trip同Trolley推断' ELSE '未知' END picker_source,\n CASE WHEN c.line_count=0 THEN 'UnknownPackage'\n WHEN c.flat_count=0 THEN 'OnlyNormalArticlePackage'\n WHEN c.flat_count=c.line_count THEN 'PureFlatPackPackage' ELSE 'MixedPackage' END package_type,\n c.flat_count,c.line_count,n.now_date snapshot_date\n FROM base b CROSS JOIN clock n\n LEFT JOIN events e ON e.trip_id=b.trip_id AND e.package_id=b.package_id\n LEFT JOIN pick_rank p ON p.trip_id=b.trip_id AND p.package_id=b.package_id AND p.rn=1\n LEFT JOIN pack_rank k ON k.trip_id=b.trip_id AND k.package_id=b.package_id AND k.rn=1\n LEFT JOIN trolley_owners o ON o.trip_id=b.trip_id AND o.trolley_id=p.trolley_id\n LEFT JOIN content c ON c.trip_id=b.trip_id AND c.package_id=b.package_id\n), marked AS (\n SELECT d.*,MIN(loading_date) OVER(PARTITION BY trip_id) first_loading_date,\n MAX(loading_date) OVER(PARTITION BY trip_id) final_loading_date,\n COUNT(*) OVER(PARTITION BY trip_id) total_packages,\n COUNT(loading_date) OVER(PARTITION BY trip_id) loaded_packages,\n CASE WHEN SUM(line_count) OVER(PARTITION BY trip_id)=0 THEN 'UnknownTrip'\n WHEN SUM(flat_count) OVER(PARTITION BY trip_id)=0 THEN 'OnlyNormalArticleTrip'\n WHEN SUM(flat_count) OVER(PARTITION BY trip_id)=SUM(line_count) OVER(PARTITION BY trip_id)\n THEN 'PureFlatPackTrip' ELSE 'MixedTrip' END trip_type\n FROM details d\n)\nSELECT m.*,\n CASE trip_status WHEN -1 THEN 'Passive' WHEN 0 THEN 'Planning' WHEN 1 THEN 'Registered' WHEN 2 THEN 'Released' WHEN 5 THEN 'Picked' WHEN 6 THEN 'Packed' WHEN 7 THEN 'Loading list printed' WHEN 8 THEN 'Delivery notes printed' WHEN 9 THEN 'Delivered (concluded)' WHEN 13 THEN 'Re-routing' WHEN 23 THEN 'ERROE' WHEN 24 THEN 'Loading confirmed, not closed' WHEN 25 THEN 'Closed' WHEN 26 THEN 'Ready for loading' WHEN 27 THEN 'Loading confirmed, closed' WHEN 29 THEN 'Consignments closed' WHEN 30 THEN 'Box calculation' ELSE 'Unknown status' END trip_status_text,\n SUM(CASE WHEN loading_date>=first_loading_date AND loading_date<=first_loading_date+45/1440 THEN 1 ELSE 0 END)\n OVER(PARTITION BY trip_id) packages_within_45,\n (final_loading_date-first_loading_date)*1440 loading_span_minutes,\n CASE WHEN trip_status=9 THEN (trip_status_date-trip_create_date)*1440 END close_minutes,\n (snapshot_date-NVL(first_loading_date,trip_create_date))*1440 elapsed_minutes,\n CASE WHEN first_loading_date IS NOT NULL THEN first_loading_date+45/1440 END handover_deadline,\n CASE WHEN trip_status=9 THEN 'CLOSED'\n WHEN first_loading_date IS NOT NULL AND (snapshot_date-first_loading_date)*1440>45 THEN 'RED'\n WHEN first_loading_date IS NOT NULL AND (snapshot_date-first_loading_date)*1440>30 THEN 'YELLOW'\n WHEN first_loading_date IS NULL AND (snapshot_date-trip_create_date)*1440>240 THEN 'RED'\n WHEN first_loading_date IS NULL AND (snapshot_date-trip_create_date)*1440>180 THEN 'YELLOW'\n ELSE 'NORMAL' END alert_level\nFROM marked m ORDER BY trip_id,package_id\n/* 默认绑定：clock_offset=8,route='%1314%',order_date_start='YYYY-MM-DD',order_date_end='YYYY-MM-DD',\nloading_user=NULL。\n历史交接以本次Trip创建之后的首个有效40日志计入；last_loading_date保留重复扫描最后时刻。\n日志窗口外记录不计入；过旧Trip可能出现缺失日志，应核对后扩大窗口。\n执行客户端须提供绑定参数；本SQL末尾无分号，方便python-oracledb直接执行。\n*/"

BASE_SQL="/* Trip现场监控：只读。绑定参数见末尾说明；一个trip/package一行。\n窗口仅筛选Trip，随后获取其全部包裹，防止45分钟指标分母缺失。\n沿用附件的SYSDATE+8/24约定，通过clock_offset可改为0。\n16/46仅代表开始，不代表完成；完成码未确认时传-1。\nloading_user NULL = 全部40日志；填写L79CRANE = 附件原口径。\n*/\nWITH clock AS (SELECT SYSDATE+:clock_offset/24 now_date FROM dual),\nselected_trips AS (\n SELECT /*+ MATERIALIZE */ a.shortr08 trip_id,a.oppdate plan_to_date,a.routeno,a.tripno,\n a.regdate trip_create_date,a.tripstat trip_status,a.statdate trip_status_date\n FROM ast085.ASTRO_VIEW_CNT_R08T1 a CROSS JOIN clock n\n WHERE a.shortr08>0 AND a.routeno LIKE :route\n AND EXISTS (SELECT 1 FROM ast085.ASTRO_VIEW_CNT_O40T2 b\n JOIN ast085.ASTRO_VIEW_CNT_O06T1 c ON c.shorto06=b.shorto06\n WHERE b.shortr08=a.shortr08 AND c.deldate>=TO_DATE(:order_date_start,'YYYY-MM-DD')\n AND c.deldate<TO_DATE(:order_date_end,'YYYY-MM-DD')+1)\n), base AS (\n SELECT /*+ MATERIALIZE */ t.trip_id,t.plan_to_date,t.routeno,t.tripno,t.trip_create_date,\n t.trip_status,t.trip_status_date,b.ecarrno package_id,\n MAX(b.stato40) package_status,MAX(b.upddate) package_status_date,\n MIN(c.deldate) order_should_dispatch_date\n FROM selected_trips t JOIN ast085.ASTRO_VIEW_CNT_O40T2 b ON b.shortr08=t.trip_id\n LEFT JOIN ast085.ASTRO_VIEW_CNT_O06T1 c ON c.shorto06=b.shorto06\n WHERE b.ecarrno IS NOT NULL\n GROUP BY t.trip_id,t.plan_to_date,t.routeno,t.tripno,t.trip_create_date,\n t.trip_status,t.trip_status_date,b.ecarrno\n) SELECT b.*,n.now_date snapshot_date FROM base b CROSS JOIN clock n"
EVENTS_SQL=', pick_rank AS (\n SELECT l.*,ROW_NUMBER() OVER(PARTITION BY trip_id,package_id ORDER BY datreg DESC,l16seqno DESC) rn\n FROM logs l WHERE l16lcode=16\n), pack_rank AS (\n SELECT l.*,ROW_NUMBER() OVER(PARTITION BY trip_id,package_id ORDER BY datreg DESC,l16seqno DESC) rn\n FROM logs l WHERE l16lcode=46\n), events AS (\n SELECT trip_id,package_id,\n MIN(CASE WHEN l16lcode=16 THEN datreg END) picking_date,\n MIN(CASE WHEN l16lcode=46 THEN datreg END) packing_date,\n MIN(CASE WHEN l16lcode=40 AND (:loading_user IS NULL OR logguser=:loading_user) THEN datreg END) loading_date,\n MAX(CASE WHEN l16lcode=40 AND (:loading_user IS NULL OR logguser=:loading_user) THEN datreg END) last_loading_date\n FROM logs GROUP BY trip_id,package_id\n), trolley_owners AS (\n SELECT trip_id,trolley_id,COUNT(DISTINCT logguser) picker_count,MIN(logguser) inferred_picker\n FROM pick_rank WHERE rn=1 AND trolley_id IS NOT NULL GROUP BY trip_id,trolley_id\n)'
PACKAGE_STATUS_LABELS = {-2: 'Forecast', 0: 'Cancelled', 3: 'During manual creation', 5: 'Advised by the ERP system', 6: 'Advised as an XDOC package', 7: 'Advised as an XDOC package by ERP', 10: 'Arrived', 12: 'Unloaded', 15: 'Unloaded OK', 20: 'Partly unpacked', 25: 'Completely unpacked', 27: 'Transit under packing', 28: 'Transit packed, not linked', 30: 'Received', 40: 'Ready to be deleted', 50: 'Registered', 55: 'Calculated', 60: 'Picking in process', 65: 'Picked', 70: 'Packed', 75: 'Closed', 80: 'Loading in process', 85: 'Loaded', 90: 'Delivered'}
def package_stage_and_action(row):
    import pandas as pd
    raw=row.get('package_status')
    try:
        numeric=float(raw)
        code=int(numeric) if numeric.is_integer() else None
    except (TypeError,ValueError,OverflowError):code=None
    label=PACKAGE_STATUS_LABELS.get(code,'Unknown status ('+('空值' if raw is None or pd.isna(raw) else str(raw))+')')
    def person(key,fallback):
        value=row.get(key)
        return fallback if value is None or pd.isna(value) or str(value).strip()=='' else str(value)
    picker=person('effective_picker','未知拣货员')
    packer=person('packer','未知打包员')
    trolley=person('trolley_id','未知Trolley')
    has=lambda col:pd.notna(row.get(col))
    if code==0:
        action='包裹已取消，不催拣/催包/催交接；核查其是否仍计入Trip，协调主管清理关联或处理关车阻塞'
    elif code==5:
        action='核查ERP通知与WMS释放/注册状态，协调主管推进准备；已具备拣货条件时再手动提高Trip优先级'
    elif code==10:
        action='核查Arrived状态对应的到达确认和后续登记/释放，协调主管确认何时可启动拣货'
    elif code==15:
        action='核查Unloaded OK状态对应的卸载确认和后续登记/释放，确认满足拣货条件后推进启动'
    elif code==30:
        action='核查Received状态对应的接收确认与注册流程；确认满足拣货条件后协调启动拣货'
    elif code==40:
        action='待删除状态，不视为已交接；由主管核查删除原因及Trip关联，避免继续催拣或误判交接完成'
    elif code==50:
        action=f'包裹已注册，跟进快速启动拣货；主管可在WMS手动提高Trip优先级，协调 {picker} 领取任务'
    elif code==60:
        action=f'通知 {picker} 快速完成拣货；定位 {trolley}，完成后立即送往包台'
    elif code==65:
        if has('packing_date'):
            action=f'联系 {packer} 跟进打包完成；必要时联系 {picker} 核查 {trolley} 是否已到包台'
        else:
            action=f'联系 {picker} 快速将 {trolley} 推至包台；联系 {packer} 或包台负责人立即启动打包'
    elif code==70:
        if has('loading_date'):action='包裹已打包且存在交接口日志，核查Loaded状态更新及Trip关车；无需重复搬运'
        else:action=f'通知 {packer} 快速将包裹放上传送带，跟进到达交接口并确认扫描'
    elif code==85:
        action='已Loaded，无需继续催拣/催包；核查剩余包裹并协调Trip关车' if has('loading_date') else '状态已Loaded但查询窗口无交接口日志；核查日志时间范围、操作员过滤和扫描记录，避免重复交接'
    elif code==90:
        action='已Delivered，无需催交接；核查Trip关车及状态一致性'
        if not has('loading_date'):action+='；当前窗口无交接口日志，历史统计需核实'
    elif code in PACKAGE_STATUS_LABELS:
        action=f'当前状态已识别为 {label}；尚未配置该状态的专门协调建议，请联系主管确认下一环节，不根据状态名称自动推断交接完成'
    else:
        action='未识别的package_status，请联系主管核实状态定义和现场进度，不自动推断执行环节'
    if has('loading_date') and code not in (70,85,90):
        action='已存在交接口日志但当前状态为 '+label+'；先核查状态/日志一致性，避免重复操作。状态对应建议：'+action
    return label,action

# 仅用于网页展示：绝不回写/替换查询原值，筛选、排序、指标继续使用原始列。
ALERT_LABELS={'RED':'🔴 RED · 超时预警','YELLOW':'🟡 YELLOW · 临近超时','NORMAL':'🟢 NORMAL · 正常','CLOSED':'⚪ CLOSED · 已关车'}
ALERT_TYPE_LABELS={'HANDOVER':'🚚 交接预警','LIFECYCLE':'⏳ 生命周期预警','CLOSED':'⚪ 已关车（不预警）'}
def alert_type_display(value):return ALERT_TYPE_LABELS.get(value,'❓ 未知预警类型')
def attach_alert_types(frame):
    import pandas as pd
    result=frame.copy(deep=True)
    closed=result.trip_status==9
    handover=result.first_loading_date.notna() & ~closed
    result['alert_type']=['CLOSED' if c else 'HANDOVER' if h else 'LIFECYCLE' for c,h in zip(closed,handover)]
    result['alert_reference_date']=result.first_loading_date.where(handover,result.trip_create_date).where(~closed,pd.NaT)
    return result

def summarize_alert_types(trips):
    summaries=[]
    for kind in ['HANDOVER','LIFECYCLE']:
        group=trips[(trips.alert_type==kind)&(trips.trip_status!=9)]
        summaries.append({'alert_type':kind,'trip_count':int(len(group)),
            'red_count':int((group.alert_level=='RED').sum()),
            'yellow_count':int((group.alert_level=='YELLOW').sum()),
            'normal_count':int((group.alert_level=='NORMAL').sum())})
    return summaries

STAGE_VISUALS = {'Cancelled': ('⚫', '已取消'), 'Advised by the ERP system': ('📨', 'ERP已通知'), 'Arrived': ('📍', '已到达'), 'Unloaded OK': ('📥', '卸载确认'), 'Received': ('📦', '已接收'), 'Ready to be deleted': ('🗑️', '待删除'), 'Registered': ('📝', '已注册'), 'Picking in process': ('🛒', '拣货中'), 'Picked': ('✅', '已拣完'), 'Packed': ('📦', '已打包'), 'Loaded': ('🚚', '已装载'), 'Delivered': ('🏁', '已交付'), 'Forecast': ('🔮', '预报'), 'During manual creation': ('📝', '人工创建中'), 'Advised as an XDOC package': ('📨', '已通知为XDOC包裹'), 'Advised as an XDOC package by ERP': ('📨', 'ERP已通知为XDOC包裹'), 'Unloaded': ('📥', '已卸载'), 'Partly unpacked': ('📂', '部分拆包'), 'Completely unpacked': ('📂', '完全拆包'), 'Transit under packing': ('📦', '中转打包中'), 'Transit packed, not linked': ('📦', '中转已打包·未关联'), 'Calculated': ('🧮', '已计算'), 'Closed': ('🔒', '已关闭'), 'Loading in process': ('🚚', '装载中')}
def alert_display(value,kind=None):
    if kind in ('HANDOVER','LIFECYCLE') and value in ('RED','YELLOW','NORMAL'):
        icon={'RED':'🔴','YELLOW':'🟡','NORMAL':'🟢'}[value]
        level={'RED':'超时','YELLOW':'临近超时','NORMAL':'正常'}[value]
        name='交接预警' if kind=='HANDOVER' else '生命周期预警'
        return f'{icon} {value} · {name} · {level}'
    return ALERT_LABELS.get(value,'❓ '+str(value))
def stage_display(value):
    icon,cn=STAGE_VISUALS.get(value,('❓','未知状态'))
    return f'{icon} {value} · {cn}'
def package_status_display(value):
    import pandas as pd
    try:
        numeric=float(value)
        code=int(numeric) if numeric.is_integer() else None
    except (TypeError,ValueError,OverflowError):code=None
    label=PACKAGE_STATUS_LABELS.get(code)
    if label is not None:
        icon,chinese=STAGE_VISUALS.get(label,('📍',''))
        suffix=' · '+chinese if chinese else ''
        return f'{icon} {code} · {label}{suffix}'
    missing=value is None or pd.isna(value)
    return '❓ '+('空值' if missing else str(value))+' · Unknown status'

def type_display(value):
    labels={'OnlyNormalArticleTrip':'📦 普通品Trip','PureFlatPackTrip':'▰ 纯FlatPack Trip','MixedTrip':'🧩 混合Trip','UnknownTrip':'❓ 未知Trip类型',
            'OnlyNormalArticlePackage':'📦 普通品包裹','PureFlatPackPackage':'▰ 纯FlatPack包裹','MixedPackage':'🧩 混合包裹','UnknownPackage':'❓ 未知包裹类型'}
    return labels.get(value,'❓ '+str(value))
def remaining_display(value):
    import pandas as pd
    if pd.isna(value):return '⚪ 尚未开始交接'
    if value<0:return f'🔴 已超时 {abs(value):.1f} 分钟'
    if value<=15:return f'🟡 剩余 {value:.1f} 分钟'
    return f'🟢 剩余 {value:.1f} 分钟'
TRIP_STATUS_LABELS = {-1: 'Passive', 0: 'Planning', 1: 'Registered', 2: 'Released', 5: 'Picked', 6: 'Packed', 7: 'Loading list printed', 8: 'Delivery notes printed', 9: 'Delivered (concluded)', 13: 'Re-routing', 23: 'ERROE', 24: 'Loading confirmed, not closed', 25: 'Closed', 26: 'Ready for loading', 27: 'Loading confirmed, closed', 29: 'Consignments closed', 30: 'Box calculation'}
TRIP_STATUS_ICONS = {0: '🗓️', 1: '📝', 2: '🚀', 5: '✅', 6: '📦', 9: '🏁', 26: '🚚', -1: '⏸️', 7: '🖨️', 8: '🧾', 13: '🔀', 23: '⚠️', 24: '🚚', 25: '🔒', 27: '🔒', 29: '🔒', 30: '🧮'}
def trip_status_display(value):
    import pandas as pd
    try:
        numeric=float(value)
        code=int(numeric) if numeric.is_integer() else None
    except (TypeError,ValueError,OverflowError):code=None
    if code in TRIP_STATUS_LABELS:
        return f'{TRIP_STATUS_ICONS[code]} {code} · {TRIP_STATUS_LABELS[code]}'
    missing=value is None or pd.isna(value)
    return '❓ '+('空值' if missing else str(value))+' · Unknown status'

def decorate_display(frame):
    import pandas as pd
    view=frame.copy(deep=True)
    if 'trip_status' in view:view['trip_status']=view.trip_status.map(trip_status_display)
    if 'alert_level' in view:
        if 'alert_type' in view:
            view['alert_level']=[alert_display(level,kind) for level,kind in zip(view.alert_level,view.alert_type)]
        else:view['alert_level']=view.alert_level.map(alert_display)
    if 'alert_type' in view:view['alert_type']=view.alert_type.map(alert_type_display)
    if 'lifecycle_assessment_level' in view:view['lifecycle_assessment_level']=view.lifecycle_assessment_level.map(lifecycle_assessment_display)
    if 'execution_stage' in view:view['execution_stage']=view.execution_stage.map(stage_display)
    for col in ['trip_type','package_type']:
        if col in view:view[col]=view[col].map(type_display)
    if 'focus' in view:view['focus']=view.focus.map(lambda v:'🎯 重点跟进' if bool(v) else '⚪ 尚未交接')
    if 'remaining_minutes' in view:view['deadline_hint']=view.remaining_minutes.map(remaining_display)
    if 'picker_source' in view:
        view['picker_source']=view.picker_source.map(lambda v:'✅ 日志确认' if v=='日志确认' else '🔎 同车推断·待确认' if v=='同Trip同Trolley推断' else '❓ 未知')
    if 'loading_date' in view:
        def handover(row):
            if pd.notna(row['loading_date']):return '✅ 已有交接口日志'
            try:status=int(float(row.get('package_status')))
            except (TypeError,ValueError,OverflowError):status=None
            if status in (85,90):return '⚠️ 状态已完成·缺日志'
            if status in (0,40):return '⚫ 取消/待删除·需核查'
            return '⏳ 暂无交接口日志'
        view['handover_check']=view.apply(handover,axis=1) if not view.empty else pd.Series(index=view.index,dtype='object')
    return view


def record_trip_mark(store,trip_id,now_epoch=None):
    """独立跟进标记：原查询不变；重复标记更新最近时间并保留历史。"""
    epoch=time.time() if now_epoch is None else float(now_epoch)
    result={str(k):dict(v) for k,v in store.items()}
    key=str(trip_id);prior=result.get(key,{})
    events=list(prior.get('events',[]));events.append(epoch)
    result[key]={'last':epoch,'count':len(events),'events':events}
    return result

def attach_trip_marks(frame,store,now_epoch=None):
    import pandas as pd
    epoch=time.time() if now_epoch is None else float(now_epoch)
    view=frame.copy(deep=True)
    records=[store.get(str(tid),{}) for tid in view.trip_id]
    view['mark_flag']=['📌 已跟进' if r.get('last') is not None else '⚪ 未标记' for r in records]
    view['last_mark_date']=pd.to_datetime([pd.Timestamp.fromtimestamp(float(r['last'])) if r.get('last') is not None else pd.NaT for r in records])
    view['mark_age_minutes']=[max(0.0,(epoch-float(r['last']))/60.0) if r.get('last') is not None else float('nan') for r in records]
    view['mark_count']=[int(r.get('count',0)) for r in records]
    return view

PACKAGE_LOOKUP_TEMPLATE="WITH pacinfo AS (\n SELECT /*+ MATERIALIZE */ r.oppdate,r.routeno,r.tripno,o.ecarrno,o.shortr08,\n o.deladr,o.regdate,o.stato40,o.upddate,o.t01value,o.shorto06,\n o6.ordno,o6.shorto04,o6.eorderid\n FROM ast085.ASTRO_VIEW_CNT_O40T2 o\n LEFT JOIN ast085.R08T1 r ON o.shortr08=r.shortr08\n LEFT JOIN ast085.O06T1 o6 ON o.shorto06=o6.shorto06\n WHERE o.shortr08>0 AND (__FILTER__)\n), package_keys AS (\n SELECT /*+ MATERIALIZE */ DISTINCT ecarrno FROM pacinfo\n), ordsource AS (\n SELECT roletype,idvalue,sysshort FROM ast085.ASTRO_VIEW_TBL_OEPARTY\n WHERE roletype='508' AND sysshort IN (SELECT shorto04 FROM pacinfo)\n), trpacouttime AS (\n SELECT ecarrno,datreg outdate FROM (\n SELECT l.ecarrno,l.datreg,l.l16seqno,\n ROW_NUMBER() OVER(PARTITION BY l.ecarrno ORDER BY l.l16seqno DESC) seq\n FROM package_keys k JOIN ast085.l16t3 l ON l.ecarrno=k.ecarrno\n WHERE l.l16lcode=40\n ) WHERE seq=1\n), trpacaudittime AS (\n SELECT ecarrno,logguser,datreg FROM (\n SELECT l.ecarrno,l.logguser,l.datreg,l.l16seqno,\n ROW_NUMBER() OVER(PARTITION BY l.ecarrno ORDER BY l.l16seqno DESC) seq\n FROM package_keys k JOIN ast085.l16t3 l ON l.ecarrno=k.ecarrno\n WHERE l.l16lcode IN (61,46)\n ) WHERE seq=1\n)\nSELECT TO_CHAR(a.shortr08,'TM9') trip_id,__DISPLAY_TRANSPORT_PACKAGE__ transport_package,a.deladr LSC,\n a.regdate trpac_create_time,a.stato40 trpac_status,a.upddate trpac_status_change_time,\n __DISPLAY_TRPAC_TRACKING_NO__ trpac_tracking_no,__DISPLAY_INTERNAL_ORDER_NO__ internal_order_no,__DISPLAY_EXTERNAL_ORDER_NO__ external_order_no,\n b.idvalue,CASE WHEN b.idvalue LIKE '549%' THEN 'DTC'\n WHEN b.idvalue LIKE '618%' THEN 'TMALL' WHEN b.idvalue LIKE '1228%' THEN 'JD'\n WHEN b.idvalue LIKE '1365%' THEN 'DY' ELSE 'STO' END ordsou,\n c.logguser auditor,c.datreg audit_time,d.outdate physical_handover_time\nFROM pacinfo a\nLEFT JOIN ordsource b ON a.shorto04=b.sysshort\nLEFT JOIN trpacaudittime c ON a.ecarrno=c.ecarrno\nLEFT JOIN trpacouttime d ON a.ecarrno=d.ecarrno\nORDER BY a.ecarrno,a.ordno,a.eorderid"
PACKAGE_RESULT_COLUMNS=['trip_id', 'transport_package', 'LSC', 'trpac_create_time', 'trpac_status', 'trpac_status_change_time', 'trpac_tracking_no', 'internal_order_no', 'external_order_no', 'idvalue', 'ordsou', 'auditor', 'audit_time', 'physical_handover_time']
PACKAGE_LOOKUP_FIELDS={
 'transport_package':'o.ecarrno','trpac_tracking_no':'o.t01value',
 'internal_order_no':'o6.ordno','external_order_no':'o6.eorderid'}
def parse_lookup_values(text):
    import re
    source=str(text or '')
    for hidden in ('\ufeff','\u200b','\u200c','\u200d','\u2060'):
        source=source.replace(hidden,'')
    source=source.strip()
    # 支持一列粘贴、CSV分隔、('A','B')以及带引号且含空格的编号。
    pattern=r''''(?:[^']|'')*'|"(?:[^"]|"")*"|[^\s,;，；()]+'''
    tokens=re.findall(pattern,source)
    result=[];seen=set()
    for token in tokens:
        token=token.strip()
        if len(token)>=2 and token[0]==token[-1] and token[0] in ("'",'"'):
            quote=token[0];token=token[1:-1].replace(quote*2,quote)
        elif len(token)>=2 and (token[0],token[-1]) in [('“','”'),('‘','’')]:
            token=token[1:-1]
        token=token.strip()
        if token and token not in seen:seen.add(token);result.append(token)
    return result

def normalize_identifier_exact(value,field='编号'):
    import pandas as pd
    from decimal import Decimal
    import numbers,math
    if value is None or pd.isna(value):return ''
    if isinstance(value,str):return value.strip()
    if isinstance(value,Decimal):
        if not value.is_finite():raise ValueError(field+'不是有限数值')
        return str(int(value)) if value==value.to_integral_value() else format(value,'f')
    if isinstance(value,numbers.Integral):return str(int(value))
    if isinstance(value,numbers.Real):
        real=float(value)
        if not math.isfinite(real):return ''
        if abs(real)>2**53:
            raise ValueError(field+'被读取为超出精确整数范围的浮点值，无法可靠还原编号；不能把该值当作有效编号查询。')
        return str(int(real)) if real.is_integer() else str(real)
    return str(value).strip()

def inspect_package_lookup_types(conn):
    import oracledb
    # 只取结果列元数据，不读取业务记录；不依赖数据字典权限。
    query='''SELECT o.ecarrno transport_package,o.t01value trpac_tracking_no,
 o6.ordno internal_order_no,o6.eorderid external_order_no
 FROM ast085.ASTRO_VIEW_CNT_O40T2 o LEFT JOIN ast085.O06T1 o6 ON o.shorto06=o6.shorto06
 WHERE 1=0'''
    numeric_types=(oracledb.DB_TYPE_NUMBER,oracledb.DB_TYPE_BINARY_FLOAT,oracledb.DB_TYPE_BINARY_DOUBLE)
    result={}
    with conn.cursor() as cur:
        cur.execute(query)
        for description in cur.description:
            field=description[0].lower();datatype=description[1]
            result[field]={'mode':'NUMBER' if datatype in numeric_types else 'TEXT','oracle_type':str(datatype)}
    missing=[field for field in PACKAGE_LOOKUP_FIELDS if field not in result]
    if missing:raise ValueError('无法检测编号字段类型：'+','.join(missing))
    return result

def build_package_lookup_sql(items,field_types=None):
    from decimal import Decimal,InvalidOperation
    if not items:raise ValueError('至少输入一个查询编号；不允许无条件全库查询。')
    field_types=field_types or {}
    groups={};binds={}
    for index,(field,value) in enumerate(items):
        if field not in PACKAGE_LOOKUP_FIELDS:raise ValueError('不支持的查询字段：'+str(field))
        name='lookup_'+str(index);token=str(value).strip()
        mode=field_types.get(field,{}).get('mode','TEXT')
        if mode=='NUMBER':
            try:
                number=Decimal(token)
                if not number.is_finite() or number!=number.to_integral_value():raise ValueError('编号必须是整数')
            except (InvalidOperation,ValueError) as e:
                raise ValueError(f'{field}在数据库中是数值型编号，输入不是有效整数：{token}。请检查是否填错字段或粘贴了标题。') from e
            # 长整数不传给驱动数值转换：绑定字符串，由Oracle转换。
            binds[name]=str(int(number));operand='TO_NUMBER(:'+name+')'
        else:binds[name]=token;operand=':'+name
        groups.setdefault(field,[]).append(operand)
    conditions=[]
    for field,names in groups.items():
        column=PACKAGE_LOOKUP_FIELDS[field]
        if field_types.get(field,{}).get('mode','TEXT')!='NUMBER':column='TRIM('+column+')'
        conditions.append(column+' IN ('+','.join(names)+')')
    sql=PACKAGE_LOOKUP_TEMPLATE.replace('__FILTER__',' OR '.join(conditions))
    projections={'transport_package':'a.ecarrno','trpac_tracking_no':'a.t01value','internal_order_no':'a.ordno','external_order_no':'a.eorderid'}
    for field,column in projections.items():
        if field_types.get(field,{}).get('mode','TEXT')=='NUMBER':
            display="TO_CHAR("+column+",'TM9','NLS_NUMERIC_CHARACTERS=''.,''')"
        else:display='TRIM('+column+')'
        sql=sql.replace('__DISPLAY_'+field.upper()+'__',display)
    return sql,binds

def execute_package_lookup(request,execute,progress,field_types=None):
    import pandas as pd
    lookup=request.get('package_lookup',{})
    if not isinstance(lookup,dict):raise ValueError('包裹查询参数必须按字段分组。')
    items=[]
    for field,values in lookup.items():
        if field not in PACKAGE_LOOKUP_FIELDS:raise ValueError('不支持的查询字段：'+str(field))
        seen=set()
        for value in values:
            token=str(value).strip()
            if token and token not in seen:items.append((field,token));seen.add(token)
    if not items:raise ValueError('至少输入一个查询编号。')
    size=min(max(int(request.get('batch_size',200)),1),500)
    parts=[];total=(len(items)+size-1)//size
    progress('包裹信息查询：开始',identifiers=int(len(items)),batches=int(total),field_types=field_types or {})
    for start in range(0,len(items),size):
        sql,binds=build_package_lookup_sql(items[start:start+size],field_types)
        progress('包裹查询：实际SQL与绑定参数',batch=int(start//size+1),lookup_sql=sql,lookup_binds={key:{'value':str(value),'python_type':type(value).__name__} for key,value in binds.items()})
        parts.append(execute(sql,binds,f'包裹信息查询：批次{start//size+1}/{total}'))
    # 任意字段OR匹配；同一行可能同时命中多个批次，只去除完全相同的结果行。
    result=pd.concat(parts,ignore_index=True).drop_duplicates().reset_index(drop=True)
    result=result.rename(columns={'lsc':'LSC'})
    missing=[field for field in PACKAGE_RESULT_COLUMNS if field not in result.columns]
    if missing:raise ValueError('包裹查询结果缺少更新SQL要求的字段：'+','.join(missing))
    result=result.loc[:,PACKAGE_RESULT_COLUMNS].copy()
    for field in list(PACKAGE_LOOKUP_FIELDS)+['trip_id','LSC']:
        if field in result:
            result[field]=result[field].map(lambda value:normalize_identifier_exact(value,field))
    for field in ['opplandate','trpac_create_time','trpac_status_change_time','audit_time','physical_handover_time']:
        if field in result:result[field]=pd.to_datetime(result[field],errors='coerce')
    progress('包裹信息查询：完成',rows=int(len(result)))
    return result

def run_package_request(st,request,total_seconds):
    import tempfile,pickle,json
    box=st.empty();meter=st.progress(0);last_stage='启动独立查询进程';trace=[];began=time.monotonic()
    with tempfile.TemporaryDirectory(prefix='trip_monitor_') as td:
        req=Path(td)/'request.json';result=Path(td)/'result.bin';prog=Path(td)/'progress.json'
        req.write_text(json.dumps(request,ensure_ascii=False),encoding='utf-8')
        env=os.environ.copy();env.pop('TRIP_MONITOR_CHILD',None)
        env['PYTHONIOENCODING']='utf-8';env['PYTHONUNBUFFERED']='1';env['PYTHONFAULTHANDLER']='1'
        flags=getattr(subprocess,'CREATE_NO_WINDOW',0) if os.name=='nt' else 0
        logpath=Path(td)/'worker.log';loghandle=open(logpath,'wb')
        st.session_state['pkg_query_error_detail']=''
        try:
            proc=subprocess.Popen([sys.executable,'-u','-X','faulthandler',str(Path(__file__).resolve()),'--db-worker',str(req),str(result),str(prog)],env=env,stdout=loghandle,stderr=subprocess.STDOUT,creationflags=flags)
        except Exception:
            loghandle.close();raise
        def capture_diagnostics():
            try:loghandle.flush()
            except Exception:pass
            logtext=logpath.read_text(encoding='utf-8',errors='replace') if logpath.exists() else ''
            fallback=Path(str(result)+'.error.txt')
            fallback_text=fallback.read_text(encoding='utf-8',errors='replace') if fallback.exists() else ''
            detail=(fallback_text+'\n'+logtext).strip().replace(DB_PASSWORD or '\x00UNCONFIGURED_SECRET\x00','***')
            st.session_state['pkg_query_error_detail']=detail
            return detail
        def read_latest_stage():
            nonlocal trace,last_stage
            if prog.exists():
                try:
                    state=json.loads(prog.read_text(encoding='utf-8'));trace=state['trace'];item=state['current'];last_stage=item['stage']
                    if 'rows' in item:last_stage+=f" · 已读取{item['rows']}行"
                except (OSError,ValueError,KeyError):pass
        timeout=int(total_seconds)
        try:
            while proc.poll() is None:
                elapsed=time.monotonic()-began
                if prog.exists():
                    try:
                        state=json.loads(prog.read_text(encoding='utf-8'));trace=state['trace'];item=state['current'];last_stage=item['stage']
                        if 'rows' in item:last_stage+=f" · 已读取{item['rows']}行"
                    except (OSError,ValueError,KeyError):pass
                box.info(f'{last_stage} ｜ 已用 {elapsed:.0f} 秒 / 上限 {timeout} 秒')
                meter.progress(min(elapsed/timeout,1.0))
                if elapsed>=timeout:
                    proc.kill();proc.wait(timeout=5);st.session_state['pkg_query_trace']=trace
                    raise TimeoutError(f'超过总超时{timeout}秒，查询进程已终止。最后阶段：{last_stage}。请减少本次编号数量或调小查询批次，并让DBA检查编号及日志表索引。')
                time.sleep(0.3)
            read_latest_stage()
            detail=capture_diagnostics()
            if not result.exists():
                st.session_state['pkg_query_trace']=trace
                tail='\n'.join(detail.splitlines()[-8:]) if detail else '没有捕获到Python异常；请排查操作系统或安全软件终止进程、内存不足。'
                raise RuntimeError(f'查询进程退出（代码{proc.returncode}），没有结果。最后阶段：{last_stage}。真实错误摘要：\n{tail}')
            try:
                with open(result,'rb') as f:payload=pickle.load(f)
            except Exception as e:
                raise RuntimeError('子进程结果文件读取失败：'+str(e)+'；请查看完整诊断日志。') from e
            st.session_state['pkg_query_trace']=payload.get('trace',trace)
            if not payload['ok']:
                st.session_state['pkg_query_error_detail']=payload.get('traceback',detail).replace(DB_PASSWORD or '\x00UNCONFIGURED_SECRET\x00','***')
                raise RuntimeError(payload['error'])
            return payload['data']
        finally:
            if proc.poll() is None:
                proc.kill()
                try:proc.wait(timeout=5)
                except Exception:pass
            try:capture_diagnostics()
            except Exception:pass
            loghandle.close()
            box.empty();meter.empty()

def merge_non_operating_ranges(ranges):
    import pandas as pd
    checked=[]
    for index,item in enumerate(ranges or [],1):
        if not isinstance(item,(list,tuple)) or len(item)!=2:raise ValueError(f'第{index}个非运作时间段必须包含开始和结束时间。')
        begin,end=pd.Timestamp(item[0]),pd.Timestamp(item[1])
        if pd.isna(begin) or pd.isna(end):raise ValueError(f'第{index}个时间段存在空时间。')
        if begin.tzinfo is not None or end.tzinfo is not None:raise ValueError('请输入与数据库业务时间一致、不带时区后缀的日期时间。')
        if end<=begin:raise ValueError(f'第{index}个时间段结束时间必须晚于开始时间。')
        checked.append((begin,end))
    checked.sort(key=lambda pair:pair[0]);merged=[]
    for begin,end in checked:
        if merged and begin<=merged[-1][1]:merged[-1]=(merged[-1][0],max(merged[-1][1],end))
        else:merged.append((begin,end))
    return [[begin.strftime('%Y-%m-%d %H:%M:%S'),end.strftime('%Y-%m-%d %H:%M:%S')] for begin,end in merged]

def parse_non_operating_ranges(text):
    import re
    ranges=[]
    timestamp=r'\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}(?::\d{2})?'
    for line_no,line in enumerate(str(text or '').splitlines(),1):
        if not line.strip():continue
        parts=re.split(r'\s*(?:~|～|至|\||→)\s*',line.strip())
        if len(parts)!=2 or any(not re.fullmatch(timestamp,item.strip()) for item in parts):
            raise ValueError(f'第{line_no}行格式不正确，请使用 YYYY-MM-DD HH:MM[:SS] ~ YYYY-MM-DD HH:MM[:SS]。')
        ranges.append([part.strip() for part in parts])
    return merge_non_operating_ranges(ranges)

def apply_non_operating_time(frame,ranges):
    """只扣创建至结束的生命周期；交接时长、首件45分钟和关车状态不改变。"""
    import pandas as pd
    merged=merge_non_operating_ranges(ranges)
    result=frame.copy(deep=True)
    unique=result.drop_duplicates('trip_id').copy().set_index('trip_id')
    starts=pd.to_datetime(unique.trip_create_date,errors='coerce')
    ends=pd.to_datetime(unique.snapshot_date,errors='coerce').where(unique.trip_status!=9,pd.to_datetime(unique.trip_status_date,errors='coerce'))
    raw=(ends-starts).dt.total_seconds()/60
    excluded=pd.Series(0.0,index=unique.index)
    valid=starts.notna() & ends.notna() & (ends>=starts)
    for begin_text,end_text in merged:
        begin,end=pd.Timestamp(begin_text),pd.Timestamp(end_text)
        overlap_begin=starts.where(starts>=begin,begin)
        overlap_end=ends.where(ends<=end,end)
        minutes=(overlap_end-overlap_begin).dt.total_seconds()/60
        excluded=excluded+minutes.where(valid & (minutes>0),0.0)
    # 防止浮点尾差造成负扣除后值；负生命周期本身仍保留用于数据质量检查。
    excluded=excluded.where(excluded<=raw.clip(lower=0),raw.clip(lower=0)).fillna(0.0)
    effective=raw-excluded
    effective=effective.where(raw<0,effective.clip(lower=0))
    unique['lifecycle_end_date']=ends
    unique['raw_lifecycle_minutes']=raw
    unique['non_operating_minutes']=excluded
    unique['effective_lifecycle_minutes']=effective
    unique['lifecycle_assessment_level']=['UNKNOWN' if pd.isna(value) or value<0 else 'RED' if value>240 else 'YELLOW' if value>180 else 'NORMAL' for value in effective]
    for col in ['lifecycle_end_date','raw_lifecycle_minutes','non_operating_minutes','effective_lifecycle_minutes','lifecycle_assessment_level']:
        result[col]=result.trip_id.map(unique[col])
    result['raw_close_minutes']=result['close_minutes']
    result['close_minutes']=result['effective_lifecycle_minutes'].where(result.trip_status==9)
    result['raw_elapsed_minutes']=result['elapsed_minutes']
    # 已有关车/交接保持原现场计时；尚无交接的未关车Trip才使用有效生命周期触发告警。
    lifecycle_active=(result.trip_status!=9)&result.first_loading_date.isna()
    result.loc[lifecycle_active,'elapsed_minutes']=result.loc[lifecycle_active,'effective_lifecycle_minutes']
    return result

def lifecycle_assessment_display(value):
    if value=='UNKNOWN':return '❓ 无有效生命周期'
    return alert_display(value,'LIFECYCLE')

def build_monitor_sql_with_non_operating(ranges,route_patterns=None):
    merged=merge_non_operating_ranges(ranges)
    rows=[]
    for begin,end in merged:
        rows.append("SELECT TO_DATE('"+begin+"','YYYY-MM-DD HH24:MI:SS') begin_date,TO_DATE('"+end+"','YYYY-MM-DD HH24:MI:SS') finish_date FROM dual")
    interval_sql=' UNION ALL '.join(rows) if rows else 'SELECT CAST(NULL AS DATE) begin_date,CAST(NULL AS DATE) finish_date FROM dual WHERE 1=0'
    cut=SQL.index('\nSELECT m.*,')
    prefix=SQL[:cut]
    final=SQL[cut:]
    extra=''', non_operating_ranges AS ('''+interval_sql+'''), lifecycle_base AS (
 SELECT m.*,CASE WHEN trip_status=9 THEN trip_status_date ELSE snapshot_date END lifecycle_end_date,
 (CASE WHEN trip_status=9 THEN trip_status_date ELSE snapshot_date END-trip_create_date)*1440 raw_lifecycle_minutes
 FROM marked m
), lifecycle_excluded AS (
 SELECT lb.*,CASE WHEN lifecycle_end_date>=trip_create_date THEN NVL((
 SELECT SUM((LEAST(n.finish_date,lb.lifecycle_end_date)-GREATEST(n.begin_date,lb.trip_create_date))*1440)
 FROM non_operating_ranges n
 WHERE n.begin_date<lb.lifecycle_end_date AND n.finish_date>lb.trip_create_date
 ),0) ELSE 0 END non_operating_minutes
 FROM lifecycle_base lb
), lifecycle_effective AS (
 SELECT le.*,raw_lifecycle_minutes-non_operating_minutes effective_lifecycle_minutes
 FROM lifecycle_excluded le
)
'''
    final=final.replace('CASE WHEN trip_status=9 THEN (trip_status_date-trip_create_date)*1440 END close_minutes,',
        "CASE WHEN trip_status=9 THEN raw_lifecycle_minutes END raw_close_minutes,\n CASE WHEN trip_status=9 THEN effective_lifecycle_minutes END close_minutes,\n CASE WHEN effective_lifecycle_minutes IS NULL OR effective_lifecycle_minutes<0 THEN 'UNKNOWN'\n WHEN effective_lifecycle_minutes>240 THEN 'RED' WHEN effective_lifecycle_minutes>180 THEN 'YELLOW' ELSE 'NORMAL' END lifecycle_assessment_level,")
    final=final.replace('(snapshot_date-NVL(first_loading_date,trip_create_date))*1440 elapsed_minutes,',
        'CASE WHEN trip_status!=9 AND first_loading_date IS NULL THEN effective_lifecycle_minutes ELSE (snapshot_date-NVL(first_loading_date,trip_create_date))*1440 END elapsed_minutes,')
    final=final.replace('first_loading_date IS NULL AND (snapshot_date-trip_create_date)*1440>',
        'first_loading_date IS NULL AND effective_lifecycle_minutes>')
    final=final.replace('FROM marked m ORDER BY','FROM lifecycle_effective m ORDER BY')
    statement='/* 非运作时间段按并集合并并扣除重合部分；关车保留CLOSED，另展示历史生命周期判定。 */\n'+prefix+extra+final
    if route_patterns is None:return statement
    statement,bindings=build_route_like_sql(statement,route_patterns)
    note='/* 路线按OR匹配；实际路线绑定名：'+', '.join(bindings)+'。如模板注释列有route，以这里的实际绑定名为准；绑定值见页面本次路线模式。 */\n'
    return note+statement

def database_worker(request_path,result_path,progress_path):
    import json,pickle,traceback,numbers
    import pandas as pd
    import oracledb
    request=json.loads(Path(request_path).read_text(encoding='utf-8'))
    began=time.monotonic(); trace=[]; conn=None
    def progress(stage,**info):
        current={'stage':stage,'seconds':round(time.monotonic()-began,1),**info}
        # 转成JSON安全值；进度失败不影响数据库查询及异常结果回传。
        current=json.loads(json.dumps(current,ensure_ascii=False,default=str))
        trace.append(current)
        target=Path(progress_path);temp=target.with_suffix('.tmp')
        try:
            temp.write_text(json.dumps({'current':current,'trace':trace},ensure_ascii=False,default=str),encoding='utf-8')
            for attempt in range(3):
                try:os.replace(temp,target);break
                except PermissionError:
                    if attempt==2:raise
                    time.sleep(0.03)
        except Exception as logging_error:
            try:print('PROGRESS_WRITE_WARNING: '+str(logging_error),file=sys.stderr,flush=True)
            except Exception:pass
    def execute(sql,binds,label):
        progress(label+'：执行SQL')
        with conn.cursor() as cur:
            cur.arraysize=1000;cur.prefetchrows=1000
            cur.execute(sql,binds)
            cols=[c[0].lower() for c in cur.description]; rows=[]
            while True:
                batch=cur.fetchmany(1000)
                if not batch: break
                rows.extend(batch);progress(label+'：读取结果',rows=len(rows))
        progress(label+'：构建DataFrame',rows=int(len(rows)))
        if request.get('package_lookup') is not None:
            id_positions={index:col for index,col in enumerate(cols) if col in ['trip_id','transport_package','trpac_tracking_no','internal_order_no','external_order_no','lsc']}
            if id_positions:
                rows=[tuple(normalize_identifier_exact(value,id_positions[index]) if index in id_positions else value for index,value in enumerate(row)) for row in rows]
        frame=pd.DataFrame.from_records(rows,columns=cols)
        progress(label+'：完成',rows=int(len(frame)))
        return frame
    try:
        progress('初始化Oracle驱动',python=sys.version.split()[0],pandas=pd.__version__,oracledb=getattr(oracledb,'__version__','unknown'))
        if request.get('client_dir'):oracledb.init_oracle_client(lib_dir=request['client_dir'])
        if not all([DSN, DB_USER, DB_PASSWORD]):
            raise ValueError('请设置 TRIP_DB_DSN、TRIP_DB_USER、TRIP_DB_PASSWORD，或填写本地 local_config.json')
        progress('连接数据库（DNS、网络、认证）')
        cp=oracledb.ConnectParams(tcp_connect_timeout=10,retry_count=0)
        conn=oracledb.connect(user=DB_USER,password=DB_PASSWORD,dsn=DSN,params=cp)
        conn.call_timeout=int(request['call_seconds'])*1000
        conn.module='TripMonitorV2'
        progress('连接成功',mode='Thin' if oracledb.is_thin_mode() else 'Thick')
        if request.get('package_lookup') is not None:
            identity=execute("SELECT SYS_CONTEXT('USERENV','DB_NAME') db_name,SYS_CONTEXT('USERENV','SERVICE_NAME') service_name,SYS_CONTEXT('USERENV','CURRENT_SCHEMA') current_schema,SYS_CONTEXT('USERENV','SERVER_HOST') server_host FROM dual",{},'包裹查询：核对数据库身份')
            progress('包裹查询：数据库身份',connection_info=identity.astype(str).to_dict('records'))
            progress('包裹查询：检测编号字段实际类型')
            field_types=inspect_package_lookup_types(conn)
            progress('包裹查询：字段类型已检测',field_types=field_types)
            package_data=execute_package_lookup(request,execute,progress,field_types)
            with open(result_path,'wb') as f:pickle.dump({'ok':True,'data':package_data,'trace':trace},f,pickle.HIGHEST_PROTOCOL)
            return
        params=request['params']
        probe=execute('SELECT SYSDATE db_sysdate,SYSDATE+:clock_offset/24 business_date FROM dual',{'clock_offset':params['clock_offset']},'连通性与时间测试')
        if request.get('diagnose'):
            result={'ok':True,'diagnostic':probe.astype(str).to_dict('records'),'trace':trace}
        else:
            validated_order_dates=order_due_date_range_parameters(params['order_date_start'],params['order_date_end'])
            params=dict(params,**validated_order_dates)
            log_cutoff=pd.Timestamp(validated_order_dates['order_date_start'])-pd.Timedelta(days=1)
            log_upper=pd.Timestamp(probe.business_date.iloc[0])
            progress('日志范围已确定',log_cutoff=str(log_cutoff),log_upper=str(log_upper),condition='datreg严格大于起点且不晚于本次查询业务时刻')
            selected_routes=parse_route_like_patterns(params.get('route_patterns',params.get('route','')))
            base_query,route_binds=build_route_like_sql(BASE_SQL,selected_routes)
            base_binds={k:params[k] for k in ('clock_offset','order_date_start','order_date_end')}
            base_binds.update(route_binds)
            progress('路线筛选已确定',route_patterns=selected_routes,route_condition='OR')
            df=execute(base_query,base_binds,'第1/4步：目标Trip及全部包裹')
            if df.empty:result={'ok':True,'data':df,'trace':trace}
            else:
                progress('第1/4步：校验并准备包裹键',rows=int(len(df)))
                required=['trip_id','package_id','trip_create_date']
                missing=[c for c in required if c not in df.columns]
                if missing:raise ValueError('查询缺少必要字段：'+','.join(missing))
                keys=df[required].drop_duplicates().copy()
                keys['trip_create_date']=pd.to_datetime(keys['trip_create_date'],errors='coerce')
                bad=keys[keys[required].isna().any(axis=1)]
                if len(bad):raise ValueError(f'存在{len(bad)}行Trip/包裹键或创建时间为空/无效，无法关联操作日志。示例：'+str(bad.head(5).to_dict('records')))
                progress('第2/4步：准备日志分批',packages=int(len(keys)),batches=int((len(keys)+int(request['batch_size'])-1)//int(request['batch_size'])))
                def oracle_value(value):
                    if hasattr(value,'item'):
                        try:value=value.item()
                        except Exception:pass
                    if isinstance(value,numbers.Integral):return int(value)
                    if isinstance(value,numbers.Real):return float(value)
                    return value
                parts=[];size=int(request['batch_size'])
                for start in range(0,len(keys),size):
                    subset=keys.iloc[start:start+size];binds={};sels=[]
                    for i,r in enumerate(subset.itertuples(index=False)):
                        sels.append(f'SELECT :t{i} trip_id,:p{i} package_id,:d{i} trip_create_date FROM dual')
                        binds.update({f't{i}':oracle_value(r.trip_id),f'p{i}':oracle_value(r.package_id),f'd{i}':r.trip_create_date.to_pydatetime()})
                    binds['loading_user']=params['loading_user']
                    binds['log_cutoff']=log_cutoff.to_pydatetime()
                    binds['log_upper']=log_upper.to_pydatetime()
                    # 包裹键驱动日志索引访问，避免全库日志与商品明细一起做大型连接。
                    q='WITH keys AS ('+' UNION ALL '.join(sels)+'''), logs AS (
 SELECT /*+ MATERIALIZE LEADING(k) USE_NL(l) */ k.trip_id,l.ecarrno package_id,
 l.pickrno trolley_id,l.logguser,l.datreg,l.l16seqno,l.l16lcode
 FROM keys k JOIN ast085.l16t3 l ON l.ecarrno=k.package_id AND l.datreg>=k.trip_create_date AND l.datreg>:log_cutoff AND l.datreg<=:log_upper
 WHERE l.l16lcode IN (16,46,40)
 )'''+EVENTS_SQL+'''
 SELECT k.trip_id,k.package_id,e.picking_date,e.packing_date,e.loading_date,e.last_loading_date,
 p.trolley_id,p.logguser picker,a.logguser packer
 FROM keys k LEFT JOIN events e ON e.trip_id=k.trip_id AND e.package_id=k.package_id
 LEFT JOIN pick_rank p ON p.trip_id=k.trip_id AND p.package_id=k.package_id AND p.rn=1
 LEFT JOIN pack_rank a ON a.trip_id=k.trip_id AND a.package_id=k.package_id AND a.rn=1'''
                    parts.append(execute(q,binds,f'第2/4步：日志批次{start//size+1}/{(len(keys)+size-1)//size}'))
                df=df.merge(pd.concat(parts,ignore_index=True),on=['trip_id','package_id'],how='left',validate='one_to_one')
                parts=[];tids=df.trip_id.drop_duplicates().tolist()
                for start in range(0,len(tids),100):
                    tb={f't{i}':oracle_value(v) for i,v in enumerate(tids[start:start+100])}
                    q='''SELECT a.shortr08 trip_id,a.ecarrno package_id,
 SUM(CASE WHEN c.pmha IN ('26PF','24PF') THEN 1 ELSE 0 END) flat_count,COUNT(c.shortl62) line_count
 FROM ast085.ASTRO_VIEW_CNT_O40T2 a
 LEFT JOIN ast085.ASTRO_VIEW_CNT_O42T2 b ON b.ocarrno=a.ocarrno
 LEFT JOIN ast085.ASTRO_VIEW_CNT_l62t1 c ON c.shortl62=b.shortl62
 WHERE a.shortr08 IN ('''+','.join(':'+k for k in tb)+') GROUP BY a.shortr08,a.ecarrno'
                    parts.append(execute(q,tb,f'第3/4步：类型批次{start//100+1}/{(len(tids)+99)//100}'))
                df=df.merge(pd.concat(parts,ignore_index=True),on=['trip_id','package_id'],how='left',validate='one_to_one')
                current=execute('SELECT SYSDATE+:clock_offset/24 snapshot_date FROM dual',{'clock_offset':params['clock_offset']},'第4/4步：同步业务时钟')
                df['snapshot_date']=current.snapshot_date.iloc[0]
                progress('第4/4步：计算预警及统计',packages=len(df))
                for c in df.columns:
                    if c.endswith('_date'):df[c]=pd.to_datetime(df[c],errors='coerce')
                for c in ['trip_id','package_id','trolley_id','picker','packer']:
                    df[c]=df[c].map(lambda x:'' if pd.isna(x) else str(int(x)) if isinstance(x,(int,float)) else str(x))
                df['effective_picker']=df.picker;df['picker_source']=df.picker.map(lambda p:'日志确认' if p else '未知')
                for (tid,trolley),g in df[df.trolley_id!=''].groupby(['trip_id','trolley_id']):
                    owners=g.loc[g.picker!='','picker'].unique()
                    if len(owners)==1:
                        mask=(df.trip_id==tid)&(df.trolley_id==trolley)&(df.picker=='')
                        df.loc[mask,'effective_picker']=owners[0];df.loc[mask,'picker_source']='同Trip同Trolley推断'
                for c in ['flat_count','line_count']:df[c]=pd.to_numeric(df[c],errors='coerce').fillna(0)
                def kind(flat,lines,suffix):
                    if lines==0:return 'Unknown'+suffix
                    if flat==0:return 'OnlyNormalArticle'+suffix
                    if flat==lines:return 'PureFlatPack'+suffix
                    return 'Mixed'+suffix
                df['package_type']=[kind(a,b,'Package') for a,b in zip(df.flat_count,df.line_count)]
                sums=df.groupby('trip_id')[['flat_count','line_count']].sum()
                df['trip_type']=df.trip_id.map({tid:kind(r.flat_count,r.line_count,'Trip') for tid,r in sums.iterrows()})
                gr=df.groupby('trip_id')
                df['first_loading_date']=gr.loading_date.transform('min')
                df['final_loading_date']=gr.loading_date.transform('max')
                df['total_packages']=gr.package_id.transform('size')
                df['loaded_packages']=gr.loading_date.transform('count')
                df['handover_deadline']=df.first_loading_date+pd.Timedelta(minutes=45)
                inside=df.loading_date.notna()&(df.loading_date>=df.first_loading_date)&(df.loading_date<=df.handover_deadline)
                df['packages_within_45']=inside.groupby(df.trip_id).transform('sum').astype(int)
                df['loading_span_minutes']=(df.final_loading_date-df.first_loading_date).dt.total_seconds()/60
                df['close_minutes']=((df.trip_status_date-df.trip_create_date).dt.total_seconds()/60).where(df.trip_status==9)
                df['elapsed_minutes']=(df.snapshot_date-df.first_loading_date.fillna(df.trip_create_date)).dt.total_seconds()/60
                non_operating=merge_non_operating_ranges(request.get('non_operating_ranges',[]))
                progress('生命周期：扣除非运作重合时间',ranges=int(len(non_operating)))
                df=apply_non_operating_time(df,non_operating)
                def alert(r):
                    if r.trip_status==9:return 'CLOSED'
                    yellow,red=(30,45) if pd.notna(r.first_loading_date) else (180,240)
                    return 'RED' if r.elapsed_minutes>red else 'YELLOW' if r.elapsed_minutes>yellow else 'NORMAL'
                df['alert_level']=df.apply(alert,axis=1)
                progress('查询及计算完成',packages=len(df),trips=df.trip_id.nunique())
                result={'ok':True,'data':df,'trace':trace}
        with open(result_path,'wb') as f:pickle.dump(result,f,pickle.HIGHEST_PROTOCOL)
    except BaseException as e:
        error_text=(type(e).__name__+': '+str(e)).replace(DB_PASSWORD or '\x00UNCONFIGURED_SECRET\x00','***')
        detail=traceback.format_exc().replace(DB_PASSWORD or '\x00UNCONFIGURED_SECRET\x00','***')
        # 先写独立纯文本备用错误；不依赖progress或pickle。
        try:Path(str(result_path)+'.error.txt').write_text(detail,encoding='utf-8')
        except Exception:pass
        try:print(detail,file=sys.stderr,flush=True)
        except Exception:pass
        try:progress('失败',error=error_text)
        except Exception:pass
        try:
            with open(result_path,'wb') as f:pickle.dump({'ok':False,'error':error_text,'traceback':detail,'trace':trace},f)
        except Exception:
            try:print('RESULT_WRITE_FAILURE:\n'+traceback.format_exc(),file=sys.stderr,flush=True)
            except Exception:pass
    finally:
        if conn is not None:
            try:conn.close()
            except Exception:pass

def launcher():
    # 系统需已安装Python；首次启动自动安装必要依赖。
    try:
        import importlib.metadata as meta
        from importlib.util import find_spec
        modern_charts=sys.version_info[:2]>=(3,10)
        required_streamlit=(1,53) if modern_charts else (1,37)
        chart_version='0.7.0' if modern_charts else '0.4.0'
        missing=[x for x in ('streamlit','pandas','oracledb','streamlit_echarts') if find_spec(x) is None]
        if find_spec('streamlit') is not None:
            try:
                parts=meta.version('streamlit').split('.')
                installed_streamlit=(int(parts[0]),int(parts[1]))
                if installed_streamlit<required_streamlit:missing.append('streamlit_version')
            except (meta.PackageNotFoundError,ValueError):missing.append('streamlit_version')
        if find_spec('streamlit_echarts') is not None:
            try:
                if meta.version('streamlit-echarts')!=chart_version:missing.append('echarts_version')
            except meta.PackageNotFoundError:missing.append('echarts_version')
        if not modern_charts and (find_spec('pyecharts') is None or find_spec('simplejson') is None):
            missing.append('legacy_echarts_dependencies')
        if missing:
            packages=[('streamlit>=1.53,<2' if modern_charts else 'streamlit>=1.37,<2'),
                      'pandas>=2,<3','oracledb>=2,<4','streamlit-echarts=='+chart_version]
            if not modern_charts:packages.append('pyecharts>=1.9,<3')
            subprocess.check_call([sys.executable,'-m','pip','install',*packages])
        with socket.socket() as s:
            s.bind(('127.0.0.1',0)); port=s.getsockname()[1]
        url=f'http://127.0.0.1:{port}'
        env=os.environ.copy(); env['TRIP_MONITOR_CHILD']='1'
        child=subprocess.Popen([sys.executable,'-m','streamlit','run',str(Path(__file__).resolve()),
            '--server.address=127.0.0.1',f'--server.port={port}','--server.headless=true',
            '--browser.gatherUsageStats=false'],env=env)
        for _ in range(120):
            if child.poll() is not None: raise RuntimeError('网页服务启动失败，请查看控制台日志。')
            try:
                with socket.create_connection(('127.0.0.1',port),timeout=0.3): break
            except OSError: time.sleep(0.5)
        else: raise TimeoutError('网页服务未能在60秒内启动。')
        webbrowser.open(url)
        print('监控页面已启动：'+url+'；关闭本窗口可停止服务。')
        try: child.wait()
        except KeyboardInterrupt: child.terminate()
    except Exception:
        traceback.print_exc()
        try:
            import tkinter.messagebox as mb
            mb.showerror('Trip监控启动失败','请确认Python、内网及依赖安装权限。\n'+traceback.format_exc())
        except Exception: pass
        try: input('按回车关闭…')
        except Exception: pass

PACKAGE_HISTORY_WIDGET_KEYS={
 'transport_package':'pkg_transport_input','trpac_tracking_no':'pkg_tracking_input',
 'internal_order_no':'pkg_internal_input','external_order_no':'pkg_external_input'}
def append_package_input_history(history,inputs,submitted_at=None,entry_id=None):
    """只存原始输入和时间，不存结果、状态或数据库连接参数；按查询次数保留最近3条。"""
    import uuid
    raw={field:str(inputs.get(field,'') or '') for field in PACKAGE_HISTORY_WIDGET_KEYS}
    previous=[]
    for entry in history or []:
        if not isinstance(entry,dict) or 'inputs' not in entry:continue
        previous.append({'id':str(entry.get('id','')),'submitted_at':float(entry.get('submitted_at',0)),
                         'inputs':{field:str(entry['inputs'].get(field,'') or '') for field in PACKAGE_HISTORY_WIDGET_KEYS}})
    if not any(parse_lookup_values(value) for value in raw.values()):return previous[:3]
    record={'id':entry_id or uuid.uuid4().hex,'submitted_at':time.time() if submitted_at is None else float(submitted_at),'inputs':raw}
    return [record]+previous[:2]

def recall_package_input_history(state,entry_id,requery=False):
    entry=next((item for item in state.get('pkg_input_history',[]) if item.get('id')==entry_id),None)
    state['pkg_history_run_pending']=False
    if entry is None:
        state['pkg_history_notice']='该条输入已不在最近3次记录中，请从当前历史重新选择。'
        return False
    # Callback在表单重绘前执行；4个框全部覆盖，空字段也回填，避免旧字段残留造成OR误查。
    for field,widget in PACKAGE_HISTORY_WIDGET_KEYS.items():state[widget]=str(entry['inputs'].get(field,'') or '')
    state['pkg_history_run_pending']=bool(requery)
    stamp=time.strftime('%Y-%m-%d %H:%M:%S',time.localtime(entry['submitted_at']))
    if requery:
        state['pkg_history_notice']='已载入 '+stamp+' 的历史输入并发起新的数据库查询；不会调用历史结果。'
    else:
        state['pkg_history_notice']='已回填 '+stamp+' 的历史输入。下方结果尚未因此更新，请点击“查询包裹信息”获取当前状态。'
    return True

def clear_package_input_history(state):
    state['pkg_input_history']=[]
    state['pkg_history_run_pending']=False
    state['pkg_history_notice']='已清空最近查询输入历史；当前输入框和当前查询结果保持不变。'

def package_history_input_preview(text):
    raw=str(text or '')
    lines=raw.splitlines()
    if len(raw)<=1200 and len(lines)<=20:return raw,False
    content='\n'.join(lines[:20])[:1200]
    return content+'\n…（这里只是预览，回填/重新查询会使用完整输入）',True

def run_package_lookup_page():
    import streamlit as st
    import pandas as pd
    import json
    st.session_state.setdefault('pkg_input_history',[])
    history_run_pending=bool(st.session_state.pop('pkg_history_run_pending',False))
    def recall_history_callback(entry_id,requery=False):
        recall_package_input_history(st.session_state,entry_id,requery)
    def clear_history_callback():
        clear_package_input_history(st.session_state)
    st.title('📦 包裹信息查询')
    st.caption('真实Oracle查询 · 单个/批量编号 · 精确匹配 · 任一字段命中即返回 · 仅提交时查询')
    with st.sidebar:
        st.header('⚙️ 包裹查询设置')
        total_seconds=st.number_input('单次查询总超时（秒）',30,1800,300,key='pkg_total_timeout')
        call_seconds=st.number_input('单次数据库调用超时（秒）',10,300,60,key='pkg_call_timeout')
        batch_size=st.selectbox('每批查询编号数',[100,200,300,500],index=1,key='pkg_batch_size')
        client_dir=st.text_input('Oracle Client目录（可选）',os.getenv('ORACLE_CLIENT_LIB_DIR',''),key='pkg_client_dir')
        st.caption('此页使用附件包裹查询SQL，不使用Trip监控页日期范围或日志操作员过滤，也不自动刷新。')
    st.info('可填任意一个或多个字段，支持换行、空格、逗号或分号批量分隔，也支持SQL式带引号列表。多个字段采用OR匹配。自动清理粘贴的零宽字符；编号全程精确文本保存；数值字段由Oracle服务端转换匹配，字符字段兼容首尾填充空格。')
    with st.form('package_lookup_form'):
        c1,c2=st.columns(2)
        with c1:
            transport=st.text_area('📦 transport_package · 包裹号',height=140,key='pkg_transport_input')
            internal=st.text_area('📝 internal_order_no · 内部订单号',height=140,key='pkg_internal_input')
        with c2:
            tracking=st.text_area('🚚 trpac_tracking_no · 运单号',height=140,key='pkg_tracking_input')
            external=st.text_area('🛍️ external_order_no · 外部订单号',height=140,key='pkg_external_input')
        submitted=st.form_submit_button('🔍 查询包裹信息',type='primary')
    if submitted or history_run_pending:
        lookup={field:parse_lookup_values(text) for field,text in [('transport_package',transport),('trpac_tracking_no',tracking),('internal_order_no',internal),('external_order_no',external)]}
        lookup={field:values for field,values in lookup.items() if values}
        if not lookup:st.warning('请至少输入一个查询编号。')
        else:
            raw_inputs={'transport_package':transport,'trpac_tracking_no':tracking,'internal_order_no':internal,'external_order_no':external}
            st.session_state['pkg_input_history']=append_package_input_history(st.session_state.get('pkg_input_history',[]),raw_inputs)
            st.session_state['pkg_last_attempt_lookup']=lookup
            request={'package_lookup':lookup,'client_dir':client_dir.strip(),'call_seconds':int(call_seconds),'batch_size':int(batch_size)}
            st.session_state['pkg_last_error']=''
            try:
                with st.spinner('查询真实包裹与订单信息…'):result=run_package_request(st,request,int(total_seconds))
                st.session_state.update(pkg_data=result,pkg_last_query=lookup,pkg_last_fetch=time.time(),pkg_result_page=1)
            except Exception as e:
                st.session_state['pkg_last_error']=str(e).replace(DB_PASSWORD or '\x00UNCONFIGURED_SECRET\x00','***')
    if st.session_state.get('pkg_history_notice'):
        st.info(st.session_state.pop('pkg_history_notice'))
    history=st.session_state.get('pkg_input_history',[])
    with st.expander('🕘 最近3次查询输入（仅保留输入）',expanded=bool(history)):
        st.caption('按提交时间从新到旧，仅保存4个编号输入与查询时间，不保存历史结果。非空查询即记录，失败/未命中也保留；重复查询记为新的一次，超过3次自动移除最早一次。历史只在当前网页会话保留。')
        st.button('🧹 清空查询输入历史',key='pkg_history_clear',on_click=clear_history_callback,disabled=not bool(history))
        if not history:
            st.caption('暂无历史输入，完成一次非空查询后会显示在这里。')
        history_labels={'transport_package':'📦 包裹号','trpac_tracking_no':'🚚 运单号','internal_order_no':'📝 内部订单号','external_order_no':'🛍️ 外部订单号'}
        for index,entry in enumerate(history,1):
            stamp=time.strftime('%Y-%m-%d %H:%M:%S',time.localtime(entry['submitted_at']))
            identifiers=sum(len(parse_lookup_values(value)) for value in entry['inputs'].values())
            st.markdown(f"#### {index}. 🕒 {stamp} · {identifiers} 个查询编号")
            st.caption('查询时间使用运行电脑本地时间。回填会替换4个输入框；重新查询使用当前页面的连接/超时设置。')
            left,right=st.columns(2)
            with left:
                st.button('↩️ 回填输入',key='pkg_history_fill_'+entry['id'],on_click=recall_history_callback,args=(entry['id'],False),help='只替换输入框，不查询数据库，也不修改当前结果。')
            with right:
                st.button('🔍 回填并重新查询',key='pkg_history_requery_'+entry['id'],on_click=recall_history_callback,args=(entry['id'],True),help='恢复这次历史输入并重新查询当前包裹信息，不复用旧结果。')
            for field,label in history_labels.items():
                value=entry['inputs'].get(field,'')
                if value.strip():
                    st.write(label+' · '+field)
                    preview_text,truncated=package_history_input_preview(value)
                    st.code(preview_text,language='text')
                    if truncated:st.caption(f'已完整保存 {len(value)} 个字符；此处仅预览前20行/1200字符。')
            st.divider()
    if st.session_state.get('pkg_last_error'):
        st.error('包裹查询失败：'+st.session_state['pkg_last_error'])
        if 'pkg_data' in st.session_state:st.warning('下方是上一次成功查询的结果，不是本次失败查询的结果。')
    if st.session_state.get('pkg_query_trace') or st.session_state.get('pkg_query_error_detail'):
        with st.expander('🩺 包裹查询进度与错误诊断',expanded=bool(st.session_state.get('pkg_last_error'))):
            trace=st.session_state.get('pkg_query_trace',[])
            summary=pd.DataFrame(trace)
            hidden=['lookup_sql','lookup_binds','connection_info','field_types']
            st.dataframe(summary.drop(columns=[field for field in hidden if field in summary],errors='ignore'),hide_index=True,use_container_width=True)
            st.write('本次实际解析的查询编号：')
            st.json(st.session_state.get('pkg_last_attempt_lookup',{}))
            for event in trace:
                if 'connection_info' in event:
                    st.write('数据库身份（请与手工SQL连接核对）：');st.json(event['connection_info'])
                if 'field_types' in event and event['field_types']:
                    st.write('编号字段类型：');st.json(event['field_types']);break
            st.download_button('⬇️ 下载查询核对报告（含实际SQL及绑定值）',json.dumps(trace,ensure_ascii=False,indent=2,default=str),file_name='package_lookup_compare.json',mime='application/json',key='pkg_compare_download')
            detail=st.session_state.get('pkg_query_error_detail','')
            if detail:
                st.code(detail,language='text')
                st.download_button('⬇️ 下载包裹查询错误日志',detail,file_name='package_query_diagnostic.txt',mime='text/plain',key='pkg_log_download')
    with st.expander('🔎 查看实际执行SQL与绑定参数',expanded=bool('pkg_data' in st.session_state and st.session_state['pkg_data'].empty)):
        for event in st.session_state.get('pkg_query_trace',[]):
            if 'lookup_sql' in event:
                st.write('批次 '+str(event.get('batch','')))
                st.code(event['lookup_sql'],language='sql')
                st.json(event.get('lookup_binds',{}))
    if 'pkg_data' not in st.session_state:return
    result=st.session_state['pkg_data']
    last_query=st.session_state.get('pkg_last_query',{})
    info=st.columns(3)
    info[0].metric('🔢 成功查询的编号数',sum(len(values) for values in last_query.values()))
    info[1].metric('📋 返回信息行',len(result))
    info[2].metric('📦 不同包裹数',int(result.transport_package.nunique()) if 'transport_package' in result else 0)
    st.caption('最近成功查询：'+time.strftime('%Y-%m-%d %H:%M:%S',time.localtime(st.session_state['pkg_last_fetch']))+'（电脑本地时间）；切换分页或查看结果不会重新查询数据库。')
    with st.expander('查看这次结果对应的查询编号'):
        for field,values in last_query.items():st.write(field+'：'+'、'.join(values))
    if result.empty:
        st.warning('本次实际执行查询返回0行。已按真实字段类型、精确文本绑定及首尾空格兼容规则匹配；请展开查询诊断，核对解析后的编号、数据库服务及实际SQL/绑定值。原附件的shortr08 > 0条件仍保留。');return
    with st.expander('🔢 编号精确值核对（可按运单/内部订单查出后复制）'):
        st.caption('下列值直接来自数据库字符串投影；不经过浮点。若与输入编号不同，请核对真实值，不自动猜测或模糊匹配。')
        check_fields=['transport_package','trpac_tracking_no','internal_order_no','external_order_no']
        st.dataframe(result.loc[:,check_fields].head(50),hide_index=True,use_container_width=True)
    rows_per_page=st.selectbox('📄 每页信息行数',[50,100,200,500],index=1,key='pkg_page_size')
    pages=(len(result)+int(rows_per_page)-1)//int(rows_per_page)
    if int(st.session_state.get('pkg_result_page',1))>pages:st.session_state['pkg_result_page']=pages
    page=st.number_input('📖 结果页码',min_value=1,max_value=pages,step=1,key='pkg_result_page')
    start=(int(page)-1)*int(rows_per_page);shown=result.iloc[start:start+int(rows_per_page)].copy()
    labels={
        'trip_id':'🚚 trip_id · Trip编号','transport_package':'📦 transport_package · 包裹号',
        'LSC':'📍 LSC','trpac_create_time':'🕒 trpac_create_time · 创建时间',
        'trpac_status':'📍 trpac_status · 包裹状态','trpac_status_change_time':'🕒 trpac_status_change_time · 状态时间',
        'trpac_tracking_no':'🚚 trpac_tracking_no · 运单号','internal_order_no':'📝 internal_order_no · 内部订单',
        'external_order_no':'🛍️ external_order_no · 外部订单','idvalue':'🏷️ idvalue · 来源ID',
        'ordsou':'🛍️ ordsou · 订单来源','auditor':'👤 auditor · 操作员',
        'audit_time':'🕒 audit_time · 审核/打包时间','physical_handover_time':'✅ physical_handover_time · 交接时间'}
    shown=shown.loc[:,PACKAGE_RESULT_COLUMNS]
    config={col:st.column_config.TextColumn(label,help='更新附件SQL字段：'+col) for col,label in labels.items() if col in shown}
    for col in ['trpac_create_time','trpac_status_change_time','audit_time','physical_handover_time']:
        if col in shown:config[col]=st.column_config.DatetimeColumn(labels[col],format='YYYY-MM-DD HH:mm:ss')
    if 'trpac_status' in shown:
        # 只修饰当前页显示副本，原查询结果/CSV的状态码和14列结构保持不变。
        shown['trpac_status']=shown['trpac_status'].map(package_status_display)
        config['trpac_status']=st.column_config.TextColumn(labels['trpac_status'],width='large',help='状态码 + execution_stage英文含义 + 中文说明；不改变数据库原始状态或CSV导出。')
    for col in shown.columns:
        if col not in ['trpac_create_time','trpac_status_change_time','audit_time','physical_handover_time','trpac_status']:
            shown[col]=shown[col].map(lambda value:normalize_identifier_exact(value,col))
    st.caption(f'第 {int(page)}/{pages} 页 · 显示第 {start+1}–{min(start+int(rows_per_page),len(result))} 行 · 所有结果已查询完成，分页只影响显示。')
    st.dataframe(shown,hide_index=True,use_container_width=True,column_config=config)
    st.download_button('⬇️ 下载全部查询结果（CSV）',result.to_csv(index=False).encode('utf-8-sig'),file_name='package_lookup_results.csv',mime='text/csv',key='pkg_csv_download')
    st.caption('附件口径：交接取40日志按l16seqno倒序的最近一条；审核/打包取61或46日志按l16seqno倒序的最近一条；订单来源按来源ID前缀映射。重复批次仅合并完全相同的结果行，不压缩一个包裹对应的多订单/多来源信息。')

def order_due_date_range_parameters(start,end):
    import pandas as pd
    if start is None or end is None:raise ValueError('请完整选择订单应交日期范围的起、止日期。')
    begin,finish=pd.Timestamp(start),pd.Timestamp(end)
    if pd.isna(begin) or pd.isna(finish):raise ValueError('订单应交日期不能留空。')
    if begin.tzinfo is not None or finish.tzinfo is not None:raise ValueError('请使用不带时区的日历日期。')
    begin,finish=begin.normalize(),finish.normalize()
    if finish<begin:raise ValueError('订单应交日期范围-止不得早于范围-起，请调整后再查询。')
    return {'order_date_start':begin.strftime('%Y-%m-%d'),'order_date_end':finish.strftime('%Y-%m-%d')}


def default_non_operating_range_for_order_dates(order_dates):
    import pandas as pd
    valid=order_due_date_range_parameters(order_dates['order_date_start'],order_dates['order_date_end'])
    evening_day=pd.Timestamp(valid['order_date_start'])-pd.Timedelta(days=1)
    final_morning=pd.Timestamp(valid['order_date_end'])
    ranges=[]
    # 起始日的前一晚开始；逐晚生成，只到结束日的早晨，白天不计非运作。
    while evening_day<final_morning:
        begin=evening_day+pd.Timedelta(hours=17,seconds=1)
        finish=evening_day+pd.Timedelta(days=1,hours=7,minutes=59,seconds=59)
        ranges.append([begin.strftime('%Y-%m-%d %H:%M:%S'),finish.strftime('%Y-%m-%d %H:%M:%S')])
        evening_day=evening_day+pd.Timedelta(days=1)
    return ranges

def synchronize_default_non_operating_range(state,order_dates):
    """第一次/订单日期改变时默认启用；同一日期的手工应用/清除不会被自动刷新覆盖。"""
    valid=order_due_date_range_parameters(order_dates['order_date_start'],order_dates['order_date_end'])
    signature=(valid['order_date_start'],valid['order_date_end'])
    state.setdefault('non_operating_ranges',[])
    state.setdefault('non_operating_saved_text','')
    state.setdefault('non_operating_input_epoch',0)
    if state.get('non_operating_default_order_dates')==signature:return False
    ranges=default_non_operating_range_for_order_dates(valid)
    text='\n'.join(begin+' ~ '+finish for begin,finish in ranges)
    state['non_operating_ranges']=merge_non_operating_ranges(ranges)
    state['non_operating_saved_text']=text
    state['non_operating_default_order_dates']=signature
    state['non_operating_input_epoch']=int(state['non_operating_input_epoch'])+1
    return True

def has_monitor_snapshot(state):
    # 成功的空DataFrame也是有效快照；不能用bool(DataFrame)判断。
    return 'data' in state and state.get('data') is not None

def query_lock_available(state):
    # 无论缓存是否异常/被清理，已锁定状态都必须允许用户解除锁定。
    return bool(state.get('query_locked',False)) or has_monitor_snapshot(state)

CLOSED_HISTOGRAM_SPECS={
 'loading_span_minutes':{'labels':['0–15','15–30','30–45','45–60','60–90','90–120','>120'],
    'bins':[0,15,30,45,60,90,120,float('inf')],'title':'首末交接时差分布（分钟）'},
 'close_minutes':{'labels':['0–60','60–120','120–180','180–240','240–360','360–480','>480'],
    'bins':[0,60,120,180,240,360,480,float('inf')],'title':'有效创建至关车时差分布（分钟）'}
}
def closed_histogram_buckets(values,metric):
    import pandas as pd
    spec=CLOSED_HISTOGRAM_SPECS[metric]
    numeric=pd.to_numeric(values,errors='coerce')
    valid=numeric.notna() & (numeric>=0) & (numeric!=float('inf')) & (numeric!=-float('inf'))
    return pd.cut(numeric.where(valid),bins=spec['bins'],labels=spec['labels'],right=True,include_lowest=True)

def closed_histogram_counts(frame,metric):
    categories=closed_histogram_buckets(frame[metric],metric)
    return {label:int((categories==label).sum()) for label in CLOSED_HISTOGRAM_SPECS[metric]['labels']}

def consume_closed_histogram_event(state,metric,event):
    if metric not in CLOSED_HISTOGRAM_SPECS or not isinstance(event,dict):return False
    bucket=event.get('bucket');token=event.get('event_id')
    epoch=int(state.get('closed_histogram_epoch',0))
    if event.get('generation')!=epoch or bucket not in CLOSED_HISTOGRAM_SPECS[metric]['labels'] or not isinstance(token,str) or not token:return False
    seen=dict(state.get('closed_histogram_seen',{}))
    if seen.get(metric)==token:return False
    seen[metric]=token;state['closed_histogram_seen']=seen
    chosen={'metric':metric,'bucket':bucket}
    current=state.get('closed_histogram_selection')
    state['closed_histogram_selection']=None if current==chosen else chosen
    return True

def consume_closed_histogram_events(state,event_pairs):
    def event_time(pair):
        event=pair[1]
        try:return int(str(event.get('event_id','')).split('-',1)[0]) if isinstance(event,dict) else -1
        except ValueError:return -1
    changed=False
    for metric,event in sorted(event_pairs,key=event_time):
        changed=consume_closed_histogram_event(state,metric,event) or changed
    return changed

def clear_closed_histogram_selection(state):
    state['closed_histogram_selection']=None
    state['closed_histogram_seen']={}
    state['closed_histogram_epoch']=int(state.get('closed_histogram_epoch',0))+1

def filter_closed_histogram_table(frame,selection):
    if not isinstance(selection,dict):return frame.copy(deep=True)
    metric,bucket=selection.get('metric'),selection.get('bucket')
    if metric not in CLOSED_HISTOGRAM_SPECS or bucket not in CLOSED_HISTOGRAM_SPECS[metric]['labels']:return frame.copy(deep=True)
    return frame.loc[closed_histogram_buckets(frame[metric],metric)==bucket].copy(deep=True)

def closed_histogram_options(frame,metric,selection=None):
    spec=CLOSED_HISTOGRAM_SPECS[metric];counts=closed_histogram_counts(frame,metric)
    bars=[]
    for index,label in enumerate(spec['labels']):
        if metric=='close_minutes':color='#16a34a' if index<=2 else '#eab308' if index==3 else '#dc2626'
        else:color='#16a34a' if index<=2 else '#dc2626'
        active=isinstance(selection,dict) and selection.get('metric')==metric and selection.get('bucket')==label
        bars.append({'value':counts[label],'itemStyle':{'color':color,'borderColor':'#0058a3' if active else color,'borderWidth':4 if active else 0,'opacity':1 if active or not selection else 0.6},'label':{'show':True,'position':'top','color':'#334155'}})
    return {'title':{'text':spec['title'],'textStyle':{'fontSize':15}},'tooltip':{'trigger':'axis','axisPointer':{'type':'shadow'}},
       'grid':{'left':45,'right':15,'bottom':60,'top':60,'containLabel':True},
       'xAxis':{'type':'category','data':spec['labels'],'axisLabel':{'interval':0,'rotate':25}},
       'yAxis':{'type':'value','name':'Trip数','minInterval':1},'series':[{'type':'bar','data':bars,'barMaxWidth':48}],
       'animation':False,'textStyle':{'fontFamily':'Noto IKEA'},'backgroundColor':'transparent'}

def extract_closed_chart_event(value):
    from collections.abc import Mapping
    if isinstance(value,Mapping):
        if 'bucket' in value and 'event_id' in value:return dict(value)
        event=value.get('chart_event')
    else:
        event=getattr(value,'chart_event',None)
    return dict(event) if isinstance(event,Mapping) else None

def toggle_alarm_queue_focus(state,kind,level=None):
    if kind not in ('HANDOVER','LIFECYCLE'):raise ValueError('不支持的预警类型。')
    if level not in (None,'RED','YELLOW','NORMAL'):raise ValueError('不支持的预警等级。')
    selected={'kind':kind,'level':level}
    state['alarm_queue_focus']=None if state.get('alarm_queue_focus')==selected else selected
    state['monitor_work_view']='🎯 现场协调台'
    state['_alarm_focus_ui_sync_pending']=True

def clear_alarm_queue_focus(state):
    state['alarm_queue_focus']=None
    state['monitor_work_view']='🎯 现场协调台'
    state['_alarm_focus_ui_sync_pending']=True

def filter_alarm_queue_focus(queue,selection):
    if not isinstance(selection,dict):return queue.copy(deep=True)
    kind,level=selection.get('kind'),selection.get('level')
    if kind not in ('HANDOVER','LIFECYCLE') or level not in (None,'RED','YELLOW','NORMAL'):return queue.copy(deep=True)
    keep=queue.alert_type==kind
    if level is not None:keep=keep & (queue.alert_level==level)
    return queue.loc[keep].copy(deep=True)

def alarm_queue_focus_label(selection):
    if not isinstance(selection,dict) or selection.get('kind') not in ('HANDOVER','LIFECYCLE'):return '全部未关车Trip'
    kind=selection['kind'];level=selection.get('level')
    return alert_type_display(kind)+' · 全部等级' if level is None else alert_display(level,kind)

def parse_route_like_patterns(text):
    # 复用已验证的文本列表解析：逗号/分号/空白分隔，保留LIKE的%和_，不自动添加通配符。
    if isinstance(text,(list,tuple)):
        patterns=[];seen=set()
        for value in text:
            token=str(value or '').strip()
            if token and token not in seen:seen.add(token);patterns.append(token)
        return patterns
    return parse_lookup_values(text)

def build_route_like_sql(sql,patterns):
    values=parse_route_like_patterns(patterns)
    marker='a.routeno LIKE :route'
    if sql.count(marker)!=1:raise ValueError('路线SQL模板缺少唯一LIKE筛选位置。')
    # 单个值沿用原绑定名；空输入保持原LIKE空值的无匹配行为，不放宽为全路线。
    if len(values)<=1:return sql,{'route':values[0] if values else ''}
    binds={'route_'+str(index):value for index,value in enumerate(values)}
    condition='('+' OR '.join('a.routeno LIKE :'+name for name in binds)+')'
    return sql.replace(marker,condition,1),binds

def run_app():
    import pandas as pd
    import oracledb
    import streamlit as st
    import streamlit.components.v1 as components
    import json, html
    st.set_page_config(page_title='Trip现场执行与交接监控',page_icon='🚚',layout='wide')
    st.markdown("""<style>
    @font-face{font-family:'Noto IKEA';src:url('https://res-qa.app.ikea.cn/ai-toolbox/fonts/noto-ikea-400.latin.woff2') format('woff2');font-weight:400}
    @font-face{font-family:'Noto IKEA';src:url('https://res-qa.app.ikea.cn/ai-toolbox/fonts/noto-ikea-700.latin.woff2') format('woff2');font-weight:700}
    @font-face{font-family:'Noto IKEA Chinese';src:url('https://res-qa.app.ikea.cn/ai-toolbox/fonts/NotoIKEASimplifiedChinese-Regular.woff2') format('woff2');font-weight:400}
    @font-face{font-family:'Noto IKEA Chinese';src:url('https://res-qa.app.ikea.cn/ai-toolbox/fonts/NotoIKEASimplifiedChinese-Bold.woff2') format('woff2');font-weight:700}
    html,body,[data-testid="stAppViewContainer"]{font-family:'Noto IKEA','Noto IKEA Chinese',sans-serif}
    .block-container{padding-top:1.4rem}
    [data-testid="stMetric"]{border:1px solid #dbe7f3;background:#edf4fb;border-radius:14px;padding:16px}
    [data-testid="stMetricValue"]{font-weight:700}
    .monitor-legend{display:flex;flex-wrap:wrap;gap:12px;margin:10px 0 18px;padding:14px 18px;background:#f5f8fc;border:1px solid #dbe7f3;border-radius:12px;color:#18364f}
    .monitor-pill{display:flex;align-items:center;gap:7px;font-size:14px}
    .monitor-lamp{width:13px;height:13px;border-radius:50%;display:inline-block;box-shadow:inset 0 1px 2px #ffffffa0,0 0 3px #0003;border:1px solid #0002}
    .monitor-red{background:#dc2626}.monitor-yellow{background:#facc15}.monitor-green{background:#16a34a}.monitor-gray{background:#a3a3a3}
    </style>""",unsafe_allow_html=True)
    page=st.sidebar.radio('📚 功能页面',['🚚 Trip现场监控','📦 包裹信息查询'],key='app_function_page')
    if page=='📦 包裹信息查询':
        run_package_lookup_page()
        return
    st.title('🚚 Trip 现场执行与交接监控')
    st.caption('真实Oracle查询 · 已形成包裹的Trip · 首件交接后45分钟目标 · 只读协调建议')
    with st.sidebar:
        st.header('⚙️ 查询与口径')
        route=st.text_input('路线 LIKE 条件','%1314%',help='可输入多个LIKE模式，用逗号、分号或空格分隔，例如 %1314%,%2945%。满足任意一个即纳入（OR）；保留%和_原含义，不自动补%。')
        route_patterns=parse_route_like_patterns(route)
        if route_patterns:st.caption('🛣️ 当前路线模式（任一匹配）：'+'；'.join(route_patterns))
        else:st.caption('🛣️ 路线条件为空时无匹配；如需所有路线，请明确输入%。')
        from datetime import date,timedelta
        st.session_state.setdefault('order_due_calendar_defaults',(date.today(),date.today()+timedelta(days=1)))
        default_start,default_end=st.session_state['order_due_calendar_defaults']
        order_start=st.date_input('订单应交日期范围-起',value=default_start,key='monitor_order_due_start',help='选择要查询的订单应交起始日期，包含当日。')
        order_end=st.date_input('订单应交日期范围-止',value=default_end,key='monitor_order_due_end',help='选择要查询的订单应交结束日期，包含整天；不得早于起始日期。')
        order_dates_valid=True
        try:
            selected_order_dates=order_due_date_range_parameters(order_start,order_end)
            st.session_state['last_valid_order_due_dates']=selected_order_dates
        except ValueError as error:
            order_dates_valid=False
            st.error(str(error))
            selected_order_dates=st.session_state.get('last_valid_order_due_dates',order_due_date_range_parameters(default_start,default_end))
            st.caption('日期无效时暂停数据库查询；已有成功快照仍可查看、标记和解除锁定。')
        st.caption('起、止日期均包含当日。默认日期为运行电脑今天至明天，可根据业务日期修改。')
        if order_dates_valid:
            fixed_log_begin=(pd.Timestamp(selected_order_dates['order_date_start'])-pd.Timedelta(days=1)).strftime('%Y-%m-%d 00:00:00')
            st.caption('🔗 操作日志范围（自动）：严格晚于 '+fixed_log_begin+'，至本次查询的数据库业务时刻；无需设置回看天数。')
        st.session_state.setdefault('non_operating_ranges',[])
        st.session_state.setdefault('non_operating_saved_text','')
        st.session_state.setdefault('non_operating_input_epoch',0)
        if order_dates_valid:
            synchronize_default_non_operating_range(st.session_state,selected_order_dates)
        with st.expander('🛑 非运作日期时间范围',expanded=True):
            st.caption('默认开启并参与计算：从订单起日前一晚开始，逐夜生成17:00:01 → 次日07:59:59，最后一段止于订单结束日早晨。订单日期改变时自动重填；同一日期下手工修改不会被刷新覆盖。')
            st.caption('默认按每天夜间拆成多段，保留各日白天的运作时间，不再将跨日范围整段扣除。若实际不符可自行修改、增减时间段后点击应用；留空应用可清除。')
            st.caption('每行一个绝对日期时间段，使用数据库业务时间；重叠或重复部分自动合并。锁定时配置变更将在解锁后生效。')
            with st.form('non_operating_ranges_form'):
                ranges_text=st.text_area('非运作日期时间范围',value=st.session_state['non_operating_saved_text'],height=180,key='non_operating_text_input_'+str(st.session_state['non_operating_input_epoch']),placeholder='YYYY-MM-DD HH:MM:SS ~ YYYY-MM-DD HH:MM:SS\n每行一段，可填写多段；留空后应用即可清除。')
                ranges_submit=st.form_submit_button('✅ 应用非运作时间范围')
            if ranges_submit:
                try:
                    merged=parse_non_operating_ranges(ranges_text)
                    st.session_state['non_operating_ranges']=merged
                    st.session_state['non_operating_saved_text']=ranges_text
                    st.success(f'已应用 {len(merged)} 段合并后的非运作时间；查询锁定时将在解锁后生效。')
                except Exception as error:st.error(str(error))
            configured=st.session_state.get('non_operating_ranges',[])
            if configured:
                for index,(begin,end) in enumerate(configured,1):st.caption(f'{index}. {begin} → {end}')
            else:st.caption('当前未配置非运作时间，不扣除任何时长。')
        offset=st.selectbox('数据库SYSDATE时间修正（小时）',[8,0],help='附件使用+8。若数据库SYSDATE已为北京时间，改为0。日志与查询时钟必须同一时区。')
        loading_user=st.text_input('40日志操作员过滤（空=全部）','',help='附件仅L79CRANE；用户业务说明40即交接口，默认全部。')
        st.caption('包裹执行阶段依据package_status；操作日志用于定位员工、Trolley和交接时间。')
        total_seconds=st.number_input('单次刷新总超时（秒）',30,900,150)
        call_seconds=st.number_input('单次数据库调用超时（秒）',10,300,60)
        batch_size=st.selectbox('日志查询每批包裹数',[100,200,300],index=1)
        client_dir=st.text_input('Oracle Client目录（可选，旧库/加密连接）',os.getenv('ORACLE_CLIENT_LIB_DIR',''))
        st.warning('连接信息来自环境变量或本地配置。仅限授权网络使用；不要上传真实配置、日志或业务数据。')
    params={'route':route,'route_patterns':route_patterns,**selected_order_dates,'clock_offset':int(offset),
        'loading_user':loading_user.strip() or None}
    non_operating_ranges=merge_non_operating_ranges(st.session_state.get('non_operating_ranges',[]))

    def query(diagnose=False):
        import tempfile,pickle
        request={'params':params,'client_dir':client_dir.strip(),'call_seconds':int(call_seconds),'batch_size':int(batch_size),'diagnose':diagnose,'non_operating_ranges':non_operating_ranges}
        box=st.empty();meter=st.progress(0);last_stage='启动独立查询进程';trace=[];began=time.monotonic()
        with tempfile.TemporaryDirectory(prefix='trip_monitor_') as td:
            req=Path(td)/'request.json';result=Path(td)/'result.bin';prog=Path(td)/'progress.json'
            req.write_text(json.dumps(request,ensure_ascii=False),encoding='utf-8')
            env=os.environ.copy();env.pop('TRIP_MONITOR_CHILD',None)
            env['PYTHONIOENCODING']='utf-8';env['PYTHONUNBUFFERED']='1';env['PYTHONFAULTHANDLER']='1'
            flags=getattr(subprocess,'CREATE_NO_WINDOW',0) if os.name=='nt' else 0
            logpath=Path(td)/'worker.log';loghandle=open(logpath,'wb')
            st.session_state['query_error_detail']=''
            try:
                proc=subprocess.Popen([sys.executable,'-u','-X','faulthandler',str(Path(__file__).resolve()),'--db-worker',str(req),str(result),str(prog)],env=env,stdout=loghandle,stderr=subprocess.STDOUT,creationflags=flags)
            except Exception:
                loghandle.close();raise
            def capture_diagnostics():
                try:loghandle.flush()
                except Exception:pass
                logtext=logpath.read_text(encoding='utf-8',errors='replace') if logpath.exists() else ''
                fallback=Path(str(result)+'.error.txt')
                fallback_text=fallback.read_text(encoding='utf-8',errors='replace') if fallback.exists() else ''
                detail=(fallback_text+'\n'+logtext).strip().replace(DB_PASSWORD or '\x00UNCONFIGURED_SECRET\x00','***')
                st.session_state['query_error_detail']=detail
                return detail
            def read_latest_stage():
                nonlocal trace,last_stage
                if prog.exists():
                    try:
                        state=json.loads(prog.read_text(encoding='utf-8'));trace=state['trace'];item=state['current'];last_stage=item['stage']
                        if 'rows' in item:last_stage+=f" · 已读取{item['rows']}行"
                    except (OSError,ValueError,KeyError):pass
            timeout=45 if diagnose else int(total_seconds)
            try:
                while proc.poll() is None:
                    elapsed=time.monotonic()-began
                    if prog.exists():
                        try:
                            state=json.loads(prog.read_text(encoding='utf-8'));trace=state['trace'];item=state['current'];last_stage=item['stage']
                            if 'rows' in item:last_stage+=f" · 已读取{item['rows']}行"
                        except (OSError,ValueError,KeyError):pass
                    box.info(f'{last_stage} ｜ 已用 {elapsed:.0f} 秒 / 上限 {timeout} 秒')
                    meter.progress(min(elapsed/timeout,1.0))
                    if elapsed>=timeout:
                        proc.kill();proc.wait(timeout=5);st.session_state['query_trace']=trace
                        raise TimeoutError(f'超过总超时{timeout}秒，查询进程已终止。最后阶段：{last_stage}。请使用连接诊断或缩小日期范围，调小日志批次，并让DBA检查日志表索引。')
                    time.sleep(0.3)
                read_latest_stage()
                detail=capture_diagnostics()
                if not result.exists():
                    st.session_state['query_trace']=trace
                    tail='\n'.join(detail.splitlines()[-8:]) if detail else '没有捕获到Python异常；请排查操作系统或安全软件终止进程、内存不足。'
                    raise RuntimeError(f'查询进程退出（代码{proc.returncode}），没有结果。最后阶段：{last_stage}。真实错误摘要：\n{tail}')
                try:
                    with open(result,'rb') as f:payload=pickle.load(f)
                except Exception as e:
                    raise RuntimeError('子进程结果文件读取失败：'+str(e)+'；请查看完整诊断日志。') from e
                st.session_state['query_trace']=payload.get('trace',trace)
                if not payload['ok']:
                    st.session_state['query_error_detail']=payload.get('traceback',detail).replace(DB_PASSWORD or '\x00UNCONFIGURED_SECRET\x00','***')
                    raise RuntimeError(payload['error'])
                return payload if diagnose else payload['data']
            finally:
                if proc.poll() is None:
                    proc.kill()
                    try:proc.wait(timeout=5)
                    except Exception:pass
                try:capture_diagnostics()
                except Exception:pass
                loghandle.close()
                box.empty();meter.empty()
    def stage(row):
        return package_stage_and_action(row)

    def show_table(frame, **kwargs):
        labels={
            'trip_id':'🚚 Trip编号','trip_status':'🚚 trip_status · 当前状态','oppdate':'🗓️ oppdate · 计划日','routno':'🛣️ routno · 线路','tripno':'🔢 tripno · Trip序号','alert_level':'🚦 预警级别/类型','alert_type':'🧭 预警类型','alert_reference_date':'🕒 预警计时基准','focus':'🎯 跟进标记',
            'trip_type':'🧩 Trip类型','package_id':'📦 包裹编号','package_type':'🧩 包裹类型',
            'package_status':'🔢 状态码','execution_stage':'📍 执行阶段',
            'total_packages':'📦 总包裹数','loaded_packages':'✅ 已交接数','handover_pct':'📊 交接进度',
            'elapsed_minutes':'⏱️ 预警计时（分钟）','remaining_minutes':'⏳ 剩余（分钟）','deadline_hint':'🚦 45分钟目标',
            'handover_deadline':'🎯 交接截止时间','trip_create_date':'🗓️ Trip创建时间','trip_status_date':'🔒 关车时间',
            'trolley_id':'🛒 Trolley编号','picker':'👤 日志拣货员','effective_picker':'👤 跟进拣货员',
            'picker_source':'🔎 拣货员依据','packer':'👤 打包员','picking_date':'🛒 开始拣货时间',
            'packing_date':'📦 开始打包时间','loading_date':'🚚 首次交接时间','handover_check':'🔍 交接核查',
            'action':'📣 建议行动','first_loading_date':'🚚 Trip首件交接','final_loading_date':'🏁 Trip末件交接',
            'loading_span_minutes':'⏱️ 首末时差（分钟）','packages_within_45':'✅ 45分钟内交接数',
            'within_45_pct':'📊 45分钟内包裹占比','close_minutes':'⏱️ 有效创建至关车（分钟）',
            'raw_close_minutes':'⏱️ 原始创建至关车（分钟）','raw_lifecycle_minutes':'⏱️ 原始生命周期（分钟）',
            'non_operating_minutes':'🛑 扣除非运作（分钟）','effective_lifecycle_minutes':'⏱️ 有效生命周期（分钟）',
            'lifecycle_end_date':'🕒 生命周期终点','lifecycle_assessment_level':'🚦 历史生命周期判定（不告警）',
            'mark_flag':'📌 跟进标记','last_mark_date':'🕒 最近标记时间','mark_age_minutes':'⏱️ 距上次标记（分钟）','mark_count':'🔁 标记次数',
            'stage':'🔎 查询阶段','seconds':'⏱️ 累计秒数','rows':'📦 读取行数','error':'⚠️ 错误',
            '数据质量问题':'⚠️ 数据质量问题'}
        display=decorate_display(frame)
        for col in ['routno','tripno']:
            if col in display:display[col]=display[col].map(lambda value:normalize_identifier_exact(value,col))
        config={col:st.column_config.TextColumn(label,help='原字段：'+col) for col,label in labels.items() if col in display.columns}
        numbers=['total_packages','loaded_packages','package_status','packages_within_45','rows','mark_count']
        minutes=['elapsed_minutes','remaining_minutes','loading_span_minutes','close_minutes','seconds','mark_age_minutes','raw_close_minutes','raw_lifecycle_minutes','non_operating_minutes','effective_lifecycle_minutes']
        for col in numbers:
            if col in display:config[col]=st.column_config.NumberColumn(labels.get(col,col),format='%d')
        for col in minutes:
            if col in display:config[col]=st.column_config.NumberColumn(labels.get(col,col),format='%.1f')
        if 'within_45_pct' in display:config['within_45_pct']=st.column_config.NumberColumn(labels['within_45_pct'],format='%.1f%%',help='45分钟内有交接口日志的包裹数 / Trip总包裹数')
        if 'handover_pct' in display:config['handover_pct']=st.column_config.ProgressColumn(labels['handover_pct'],min_value=0,max_value=100,format='%.0f%%',help='有效交接口日志包裹数 / Trip总包裹数；不按包裹状态码计算')
        for col in display.columns:
            if col.endswith('_date') or col=='handover_deadline':
                config[col]=st.column_config.DatetimeColumn(labels.get(col,col),format='YYYY-MM-DD HH:mm:ss',help='原字段：'+col+'；显示业务时间，可在单元格中查看')
        if 'oppdate' in display:
            config['oppdate']=st.column_config.DatetimeColumn(labels['oppdate'],format='YYYY-MM-DD',help='来源：ASTRO_VIEW_CNT_R08T1.oppdate；显示计划日，原始日期时间值不改变。')
        if 'routno' in display:
            config['routno']=st.column_config.TextColumn(labels['routno'],help='来源：ASTRO_VIEW_CNT_R08T1.routeno；页面按要求命名为routno。')
        if 'tripno' in display:
            config['tripno']=st.column_config.TextColumn(labels['tripno'],help='来源：ASTRO_VIEW_CNT_R08T1.tripno；Trip序号，与trip_id不同。')
        if 'action' in display:config['action']=st.column_config.TextColumn(labels['action'],width='large',help='仅协调建议，不自动执行WMS操作或发送通知')
        st.dataframe(display,hide_index=True,use_container_width=True,column_config=config,**kwargs)

    def interactive_closed_histogram(frame,metric,epoch,renderer='svg'):
        try:
            from streamlit_echarts import st_echarts
        except ImportError as error:
            st.error('图表依赖未准备好：'+str(error)+'。请关闭服务后双击本版脚本自动安装匹配版本。')
            return None
        event_js="function(params) { if(params.componentType!=='series') { return null; } return {bucket:String(params.name),event_id:Date.now().toString()+'-'+Math.random().toString(16).slice(2),generation:"+str(int(epoch))+"}; }"
        try:
            value=st_echarts(options=closed_histogram_options(frame,metric,st.session_state.get('closed_histogram_selection')),
                             events={'click':event_js},height='380px',width='100%',renderer=renderer,
                             key='closed_histogram_'+metric+'_'+str(int(epoch))+'_'+renderer)
            return extract_closed_chart_event(value)
        except Exception as error:
            st.error('图表渲染异常：'+str(error)+'；可尝试切换SVG/Canvas或重建图表。下方表格不受影响。')
            return None

    def toggle_alarm_focus_callback(kind,level=None):
        toggle_alarm_queue_focus(st.session_state,kind,level)
    def clear_alarm_focus_callback():
        clear_alarm_queue_focus(st.session_state)

    def clear_closed_histograms_callback():
        clear_closed_histogram_selection(st.session_state)

    def rebuild_closed_histograms_callback():
        # 保留所选分段，只重建图形，不主动访问数据库。
        st.session_state['closed_histogram_epoch']=int(st.session_state.get('closed_histogram_epoch',0))+1
        st.session_state['closed_histogram_seen']={}
        st.session_state['_histogram_ui_sync_pending']=True

    st.session_state.setdefault('query_locked',False)
    st.session_state.setdefault('trip_marks',{})
    def toggle_query_lock():
        currently_locked=bool(st.session_state.get('query_locked',False))
        if not currently_locked and not has_monitor_snapshot(st.session_state):
            st.session_state['lock_notice']='尚无成功查询快照，不能锁定；请先完成一次监控查询。'
            return
        locked=not currently_locked
        st.session_state['query_locked']=locked
        if not locked:
            # 从解除锁定起重新计时；若查询条件改变，由原key机制触发查询。
            st.session_state['last_fetch_attempt']=time.time()
    def mark_trip_callback(trip_id):
        st.session_state['trip_marks']=record_trip_mark(st.session_state.get('trip_marks',{}),trip_id)
        st.session_state['mark_notice']='📌 已记录 Trip '+str(trip_id)+' 的本次跟进时间'
    def clear_trip_mark_callback(trip_id):
        marks=dict(st.session_state.get('trip_marks',{}));marks.pop(str(trip_id),None)
        st.session_state['trip_marks']=marks
        st.session_state['mark_notice']='已清除 Trip '+str(trip_id)+' 的标记'
    query_locked=bool(st.session_state.get('query_locked',False))
    # 该按钮在fragment之外：缓存就绪后需完整重绘一次，才能更新disabled状态。
    lock_button_available=query_lock_available(st.session_state)
    st.button('🔓 解除查询锁定' if query_locked else '🔒 查询锁定',key='query_lock_toggle',
              on_click=toggle_query_lock,disabled=not lock_button_available,
              help='锁定当前成功查询快照并暂停自动查询；首次查询成功后自动启用。标记和筛选仍可使用，解锁后恢复180秒自动刷新。')
    if st.session_state.get('lock_notice'):
        st.warning(st.session_state.pop('lock_notice'))
    if not lock_button_available:
        st.info('⏳ 查询锁定等待首次成功快照。查询成功后按钮会自动启用；若查询失败，请先使用强制刷新或连接诊断。')
    if query_locked:
        st.warning('🔒 查询已锁定：暂停自动刷新及强制刷新，保留当前数据快照。筛选、查看和Trip标记仍可操作；侧栏条件变更将在解锁后生效。')
    else:
        st.caption('🔓 查询未锁定：每180秒自动刷新。需要稳定查看或协调时，请先点击“查询锁定”。')

    @st.fragment(run_every=None if query_locked else '180s')
    def dashboard():
        synchronizing_lock_ui=bool(st.session_state.pop('_lock_ui_sync_pending',False))
        synchronizing_histogram_ui=bool(st.session_state.pop('_histogram_ui_sync_pending',False))
        synchronizing_alarm_focus_ui=bool(st.session_state.pop('_alarm_focus_ui_sync_pending',False))
        locked=bool(st.session_state.get('query_locked',False))
        force=st.button('🔄 强制刷新数据库',type='primary',disabled=locked or not order_dates_valid)
        diagnose_clicked=st.button('🩺 连接诊断（仅连接及查询DUAL，45秒上限）',disabled=locked)
        if diagnose_clicked and not synchronizing_lock_ui and not synchronizing_histogram_ui:
            try:
                diagnostic=query(diagnose=True)
                st.success('连接与简单查询成功。业务查询若超时，请查看阶段耗时定位慢SQL。')
                st.json(diagnostic['diagnostic'])
            except Exception as e: st.error('连接诊断失败：'+str(e))
        requested_key=json.dumps(params,sort_keys=True)+client_dir+str(batch_size)+json.dumps(non_operating_ranges,ensure_ascii=False)
        key=st.session_state.get('query_key',requested_key) if locked or not order_dates_valid else requested_key
        # 统计卡片点击只筛选当前快照；真正查询条件改变仍按原机制查询。
        focus_only_rerun=synchronizing_alarm_focus_ui and not force and st.session_state.get('query_key')==key
        expired=time.time()-st.session_state.get('last_fetch_attempt',0)>=180
        failed=False
        if order_dates_valid and not synchronizing_lock_ui and not synchronizing_histogram_ui and not focus_only_rerun and not locked and not diagnose_clicked and (force or expired or key!=st.session_state.get('attempt_key')):
            st.session_state['last_fetch_attempt']=time.time()
            st.session_state['attempt_key']=key
            try:
                with st.spinner('查询真实订单与操作历史…'):
                    data=query()
                st.session_state.update(data=data,last_fetch=time.time(),query_key=key,last_error='',snapshot_non_operating_ranges=non_operating_ranges,snapshot_order_due_dates=dict(selected_order_dates),snapshot_route_patterns=list(route_patterns))
            except Exception as e:
                failed=True
                st.session_state['last_error']=str(e).replace(DB_PASSWORD or '\x00UNCONFIGURED_SECRET\x00','***')
        if query_lock_available(st.session_state)!=lock_button_available:
            # 局部刷新不会重画外部按钮；只在可用性变化时完整重绘，避免周期性闪烁/重绘循环。
            st.session_state['_lock_ui_sync_pending']=True
            st.rerun()
        if st.session_state.get('last_error'):
            st.error('数据库刷新失败：'+st.session_state['last_error'])
            st.warning('以下若有数据，是上一次成功快照，不能作为当前状态；请先恢复连接。')
        with st.expander('🩺 查询诊断：阶段、耗时、读取行数',expanded=bool(st.session_state.get('last_error'))):
            show_table(pd.DataFrame(st.session_state.get('query_trace',[])))
            detail=st.session_state.get('query_error_detail','')
            if detail:
                st.code(detail,language='text')
                st.download_button('下载完整错误日志',detail,file_name='trip_monitor_diagnostic.txt',mime='text/plain')
            st.caption('连接阶段超时：检查VPN、DNS、1521端口和Oracle Client；第1步慢：日期及路线；第2步慢：l16t3包裹/时间索引；第3步慢：包裹内容视图及连接键索引。')
        if 'data' not in st.session_state or key!=st.session_state.get('query_key'): return
        df=st.session_state['data'].copy()
        st.caption('最近成功读取：'+time.strftime('%Y-%m-%d %H:%M:%S',time.localtime(st.session_state['last_fetch']))+('（电脑本地时间）；🔒 已锁定快照，自动刷新暂停。' if locked else '（电脑本地时间）；自动刷新180秒，仅页面活动时生效。'))
        if df.empty: st.info('查询范围内没有已经形成包裹的Trip；未释放且无包裹的Trip不进入监控。'); return
        applied_routes=st.session_state.get('snapshot_route_patterns',[])
        st.caption('🛣️ 本次成功快照路线（OR）：'+('；'.join(applied_routes) if applied_routes else '空条件（无匹配）'))
        if locked and route_patterns!=applied_routes:st.warning('🔒 路线条件已修改；当前仍展示锁定快照，解除锁定后应用新路线。')
        applied_order_dates=st.session_state.get('snapshot_order_due_dates',{})
        if applied_order_dates:
            st.caption('📅 本次查询订单应交日期：'+applied_order_dates['order_date_start']+' 至 '+applied_order_dates['order_date_end']+'（起止当日均包含）。')
            if locked and selected_order_dates!=applied_order_dates:st.warning('🔒 订单日期范围已修改；当前仍展示锁定快照，解除锁定后使用新日期查询。')
        if not order_dates_valid:st.warning('当前日期范围无效：以下是之前成功查询的快照，请先调整日期再刷新。')
        applied_non_operating=st.session_state.get('snapshot_non_operating_ranges',[])
        with st.expander('🛑 本次结果采用的非运作日期时间范围',expanded=bool(applied_non_operating)):
            if applied_non_operating:
                for begin,end in applied_non_operating:st.write(f'🛑 {begin} → {end}')
            else:st.caption('本次结果未扣除非运作时间。')
            st.caption('生命周期=原始创建至结束分钟数−非运作重合分钟数；重叠时间段取并集。交接预警和首件后45分钟交接指标不扣除。')
        if locked and non_operating_ranges!=applied_non_operating:st.warning('🔒 非运作时间配置已修改，当前仍展示锁定快照；解锁后使用新配置刷新。')
        snapshot=df['snapshot_date'].iloc[0]
        log_cutoff_display=next((x.get('log_cutoff') for x in st.session_state.get('query_trace',[]) if 'log_cutoff' in x), '未记录')
        log_upper_display=next((x.get('log_upper') for x in st.session_state.get('query_trace',[]) if 'log_upper' in x),'未记录')
        st.caption(f'操作日志窗口：{log_cutoff_display} < datreg ≤ {log_upper_display}；起点为所选订单起日前一天零点，上限为本次查询开始时的数据库业务时刻，所有日志批次一致。')
        if log_cutoff_display!='未记录' and log_upper_display!='未记录' and pd.Timestamp(log_cutoff_display)>=pd.Timestamp(log_upper_display):
            st.warning('订单起日前一天零点尚未早于当前业务时刻，按固定规则此时日志窗口没有记录。')
        old_trip_count=df.loc[df.trip_create_date<=pd.Timestamp(log_cutoff_display),'trip_id'].nunique() if log_cutoff_display!='未记录' else 0
        if old_trip_count: st.warning(f'{old_trip_count} 个Trip创建时间早于或等于日志窗口起点，较早的操作可能被筛除；未交接、未开始和统计值可能不完整，必要时核对现场日志或调整订单起始日期；日志起点固定为该日期前一天。')
        st.caption('数据库业务时间：'+str(snapshot)+'；阈值按未四舍五入的原始分钟计算。')
        out=df.apply(stage,axis=1); df['execution_stage']=[x[0] for x in out]; df['action']=[x[1] for x in out]
        df['within_45_pct']=df['packages_within_45']/df['total_packages']*100
        trips=attach_alert_types(df.drop_duplicates('trip_id').copy())
        trips['focus']=trips.first_loading_date.notna() & (trips.trip_status!=9)
        trips['remaining_minutes']=(trips.handover_deadline-snapshot).dt.total_seconds()/60
        trips['handover_pct']=trips.loaded_packages/trips.total_packages*100
        st.markdown('<div class="monitor-legend"><span class="monitor-pill"><i class="monitor-lamp monitor-red"></i>RED · 超时预警</span><span class="monitor-pill"><i class="monitor-lamp monitor-yellow"></i>YELLOW · 临近超时</span><span class="monitor-pill"><i class="monitor-lamp monitor-green"></i>NORMAL · 正常</span><span class="monitor-pill"><i class="monitor-lamp monitor-gray"></i>CLOSED · 已关车</span><span class="monitor-pill">🎯 已开始交接，重点跟进</span></div>',unsafe_allow_html=True)
        st.caption('🚚 交接预警：已开始交接，按首件时间计时；⏳ 生命周期预警：尚无交接，按Trip创建时间计时。红/黄/绿表示各自等级，未新增并行的第二套告警。')
        search=st.text_input('🔍 快速定位 Trip / 包裹 / Trolley / 员工',key='search')
        types=st.multiselect('🧩 Trip类型',sorted(trips.trip_type.dropna().unique()),key='types',format_func=type_display)
        alarm_types=st.multiselect('🧭 预警类型',['HANDOVER','LIFECYCLE','CLOSED'],key='alert_kind_filter',format_func=alert_type_display)
        levels=st.multiselect('🚦 预警级别',['RED','YELLOW','NORMAL','CLOSED'],key='levels',format_func=alert_display)
        if types: trips=trips[trips.trip_type.isin(types)]
        if alarm_types: trips=trips[trips.alert_type.isin(alarm_types)]
        if levels: trips=trips[trips.alert_level.isin(levels)]
        if search:
            mask=df[['trip_id','package_id','trolley_id','effective_picker','packer']].astype(str).apply(lambda s:s.str.contains(search,case=False,regex=False)).any(axis=1)
            trips=trips[trips.trip_id.isin(df.loc[mask,'trip_id'])]
        df=df[df.trip_id.isin(trips.trip_id)]
        cols=st.columns(5)
        for c,label,val in zip(cols,['🚚 监控Trip','🎯 重点跟进','🔴 红色预警（合计）','🟡 黄色预警（合计）','📦 未交接包裹'],[len(trips),int(trips.focus.sum()),int((trips.alert_level=='RED').sum()),int((trips.alert_level=='YELLOW').sum()),int(df.loading_date.isna().sum())]): c.metric(label,val)
        st.subheader('🚦 两类预警统计')
        st.caption('以下按当前筛选结果统计未关车Trip；交接预警和生命周期预警沿用原互斥分支，每个Trip只归入一种，已关车不计入。')
        alarm_panels=st.columns(2)
        for panel,summary in zip(alarm_panels,summarize_alert_types(trips)):
            with panel:
                kind=summary['alert_type']
                st.markdown('#### '+alert_type_display(kind))
                st.caption('基准：首件交接口时间；>30分钟黄色，>45分钟红色。' if kind=='HANDOVER' else '基准：Trip创建时间（尚无交接），扣除非运作重合时间；有效>180分钟黄色，>240分钟红色。')
                cards=st.columns(4)
                for card,label,value,level in zip(cards,['🚚 Trip数','🔴 RED','🟡 YELLOW','🟢 NORMAL'],[summary['trip_count'],summary['red_count'],summary['yellow_count'],summary['normal_count']],[None,'RED','YELLOW','NORMAL']):
                    card.metric(label,value)
                    selected=st.session_state.get('alarm_queue_focus')=={'kind':kind,'level':level}
                    card.button(('✅ 已聚焦 · ' if selected else '🔎 查看 · ')+str(value)+' 个Trip',
                        key='alarm_focus_'+kind+'_'+(level or 'ALL'),on_click=toggle_alarm_focus_callback,args=(kind,level),
                        type='primary' if selected else 'secondary',use_container_width=True,
                        help='只联动协调队列，不改变上方统计。再次点击同一项取消聚焦；点击另一项替换条件。')
        st.caption('🔎 点击任一统计数字下方的“查看”按钮，协调队列只展示对应预警类型/等级；统计数字仍以当前查询和全局筛选范围为准。')
        if st.session_state.get('alarm_queue_focus'):
            st.info('🎯 当前队列聚焦：'+alarm_queue_focus_label(st.session_state['alarm_queue_focus']))
        st.button('↩️ 清除预警聚焦，显示全部协调队列',key='clear_alarm_queue_focus',on_click=clear_alarm_focus_callback,
                  disabled=not bool(st.session_state.get('alarm_queue_focus')))
        # 页面切换时保留原来各视图的筛选控件值，避免隐藏控件被Streamlit清理。
        for widget_key in ['selected_trip','pending','stage_filter','closed_chart_render_mode']:
            if widget_key in st.session_state:st.session_state[widget_key]=st.session_state[widget_key]
        monitor_view=st.radio('监控工作视图',['🎯 现场协调台','📊 已关车统计','🔎 口径与数据质量'],horizontal=True,key='monitor_work_view',label_visibility='collapsed')
        if monitor_view=='🎯 现场协调台':
            queue=trips[trips.trip_status!=9].copy()
            queue['rank']=queue.alert_level.map({'RED':0,'YELLOW':1,'NORMAL':2})
            queue=queue.sort_values(['focus','rank','elapsed_minutes'],ascending=[False,True,False])
            queue=attach_trip_marks(queue,st.session_state.get('trip_marks',{}))
            all_queue_count=len(queue)
            queue_focus=st.session_state.get('alarm_queue_focus')
            queue=filter_alarm_queue_focus(queue,queue_focus)
            st.subheader('🎯 协调队列｜已开始交接的Trip优先')
            if queue_focus:
                st.caption('🎯 '+alarm_queue_focus_label(queue_focus)+f' ｜ 展示 {len(queue)}/{all_queue_count} 个当前范围内未关车Trip。聚焦不改变原查询/预警规则。')
            else:st.caption(f'📋 未聚焦：展示当前范围全部 {all_queue_count} 个未关车Trip。')
            st.caption('📌 标记表示人工跟进记录，不表示订单完成；相同Trip在后续查询中仍存在时，标记保持。时间使用运行电脑本地时间。')
            st.button('⏱️ 更新标记时长（不主动查询数据库）',key='update_mark_age',help='锁定时可更新距上次标记时长，不会查询数据库。未锁定时仍遵循正常自动刷新规则。')
            st.caption('标记时长计算至本次页面呈现：'+time.strftime('%Y-%m-%d %H:%M:%S',time.localtime()))
            if st.session_state.get('mark_notice'):st.success(st.session_state.pop('mark_notice'))
            view=['trip_id','trip_status','plan_to_date','routeno','tripno','mark_flag','last_mark_date','mark_age_minutes','mark_count','alert_type','alert_level','alert_reference_date','focus','trip_type','total_packages','loaded_packages','handover_pct','elapsed_minutes','raw_lifecycle_minutes','non_operating_minutes','effective_lifecycle_minutes','remaining_minutes','handover_deadline','trip_create_date']
            show_table(queue[view].rename(columns={'plan_to_date':'oppdate','routeno':'routno'}))
            if queue.empty:
                st.info('当前预警聚焦条件没有匹配Trip；可清除聚焦查看其他未关车Trip。' if queue_focus else '当前筛选范围没有未关车Trip。')
            else:
                trip_labels={r.trip_id:alert_display(r.alert_level,r.alert_type)+' ｜ Trip '+str(r.trip_id) for r in queue[['trip_id','alert_level','alert_type']].itertuples(index=False)}
                # 聚焦后旧Trip可能不在选择列表中：先同步合法选择，避免看到非聚焦Trip详情。
                visible_trip_ids=queue.trip_id.tolist()
                if st.session_state.get('selected_trip') not in visible_trip_ids:
                    st.session_state['selected_trip']=visible_trip_ids[0]
                tid=st.selectbox('🚚 选择Trip查看包裹、员工与处置建议',queue.trip_id.tolist(),key='selected_trip',format_func=lambda x:trip_labels.get(x,str(x)))
                existing_mark=st.session_state.get('trip_marks',{}).get(str(tid))
                mark_cols=st.columns([2,2,4])
                with mark_cols[0]:
                    st.button('📌 再次标记本Trip' if existing_mark else '📌 标记本Trip已跟进',key='mark_selected_trip',
                              on_click=mark_trip_callback,args=(tid,),type='primary',help='记录本次跟进时间；再次标记会重置距上次标记时长，并保留历史。')
                with mark_cols[1]:
                    st.button('🧹 清除本Trip标记',key='clear_selected_trip_mark',on_click=clear_trip_mark_callback,args=(tid,),disabled=not bool(existing_mark))
                with mark_cols[2]:
                    if existing_mark:
                        local_mark=time.strftime('%Y-%m-%d %H:%M:%S',time.localtime(existing_mark['last']))
                        age=max(0.0,(time.time()-existing_mark['last'])/60.0)
                        st.info(f"📌 最近跟进：{local_mark} ｜ 距今 {age:.1f} 分钟 ｜ 累计 {existing_mark['count']} 次")
                    else:st.info('⚪ 本Trip尚未标记跟进')
                if existing_mark:
                    with st.expander('🕒 本Trip跟进标记历史'):
                        events=existing_mark.get('events',[])
                        history=pd.DataFrame([{'跟进次数':index+1,'标记时间（电脑本地）':time.strftime('%Y-%m-%d %H:%M:%S',time.localtime(epoch))} for index,epoch in enumerate(events)])
                        st.dataframe(history.iloc[::-1],hide_index=True,use_container_width=True)
                pk=df[df.trip_id==tid].copy(); tr=queue[queue.trip_id==tid].iloc[0]
                if tr['focus']:
                    banner=f"{alert_display(tr.alert_level,tr.alert_type)} ｜ Trip {tid} ｜ 首件：{tr.first_loading_date} ｜ 截止：{tr.handover_deadline} ｜ {remaining_display(tr.remaining_minutes)}"
                    if tr.alert_level=='RED':st.error(banner)
                    elif tr.alert_level=='YELLOW':st.warning(banner)
                    else:st.info(banner)
                    st.progress(min(max(float(tr.loaded_packages/tr.total_packages),0.0),1.0),text=f"📦 交接进度 {int(tr.loaded_packages)}/{int(tr.total_packages)} 件 · {tr.handover_pct:.1f}%")
                    if tr.loaded_packages==tr.total_packages: st.info('全部包裹已交接但Trip未关车：联系主管核查关车操作。')
                else:
                    banner=f'{alert_display(tr.alert_level,tr.alert_type)} ｜ Trip {tid} 尚无交接 ｜ 创建：{tr.trip_create_date} ｜ 原始 {tr.raw_lifecycle_minutes:.1f} 分钟 − 非运作 {tr.non_operating_minutes:.1f} 分钟 = 有效 {tr.effective_lifecycle_minutes:.1f} 分钟。'
                    if tr.alert_level=='RED':st.error(banner)
                    elif tr.alert_level=='YELLOW':st.warning(banner)
                    else:st.info(banner)
                only_pending=st.checkbox('📦 只看未交接包裹',True,key='pending')
                if only_pending: pk=pk[pk.loading_date.isna()]
                stage_filter=st.multiselect('📍 包裹环节筛选',sorted(pk.execution_stage.unique()),key='stage_filter',format_func=stage_display)
                if stage_filter: pk=pk[pk.execution_stage.isin(stage_filter)]
                show_table(pk[['package_id','package_type','package_status','execution_stage','trolley_id','picker','effective_picker','picker_source','packer','picking_date','packing_date','loading_date','action']])
                for phase,g in pk.groupby('execution_stage',sort=False):
                    with st.expander(f'{stage_display(phase)} · {len(g)} 件',expanded=True):
                        for _,r in g.iterrows(): st.write(f"📦 包裹 {r.package_id} ｜ 👤 {r.effective_picker or '未知拣货员'} ｜ 🛒 {r.trolley_id or '未知Trolley'} ｜ 📣 {r.action}")
                st.caption('提高优先级、通知员工等由用户在WMS/通讯工具执行。本工具不修改Oracle，也不自动发送通知。')
        if monitor_view=='📊 已关车统计':
            closed=trips[trips.trip_status==9].copy()
            valid=closed[closed.loading_span_minutes.notna() & (closed.loading_span_minutes>=0)]
            cv=closed[closed.close_minutes.notna() & (closed.close_minutes>=0)]
            ratio=(int((valid.loading_span_minutes<=45).sum())/len(closed)*100) if len(closed) else None
            cc=st.columns(4)
            cc[0].metric('🔒 已关车Trip',len(closed))
            cc[1].metric('⏱️ 首末交接平均分钟',f'{valid.loading_span_minutes.mean():.1f}' if len(valid) else '无有效值')
            cc[2].metric('🎯 首末≤45分钟 / 全部已关车',f'{ratio:.1f}%' if ratio is not None else '无有效值')
            cc[3].metric('⏱️ 有效创建至关车平均分钟',f'{cv.close_minutes.mean():.1f}' if len(cv) else '无有效值')
            st.caption(f'首末交接均值有效样本 {len(valid)}；创建关车均值有效样本 {len(cv)}。缺失交接Trip保留在全部已关车比例分母中。')
            st.session_state.setdefault('closed_histogram_selection',None)
            st.session_state.setdefault('closed_histogram_seen',{})
            st.session_state.setdefault('closed_histogram_epoch',0)
            tools=st.columns([3,2,2])
            with tools[0]:
                st.button('↩️ 清除柱形选择，显示全量已关车Trip',key='clear_closed_histogram',
                          on_click=clear_closed_histograms_callback,disabled=not bool(st.session_state.get('closed_histogram_selection')))
            with tools[1]:
                render_choice=st.selectbox('图表绘制方式',['SVG（推荐）','Canvas（兼容）'],key='closed_chart_render_mode',label_visibility='collapsed')
            with tools[2]:
                st.button('🔄 重建图表（不查库）',key='rebuild_closed_histograms',on_click=rebuild_closed_histograms_callback)
            chart_renderer='canvas' if render_choice.startswith('Canvas') else 'svg'
            st.caption('点击任一柱形筛选下方表格；再次点同一柱形可取消。选择另一图的柱形会替换原选择，不叠加。上方指标与两图仍按当前全量已关车范围统计。')
            c1,c2=st.columns(2)
            epoch=int(st.session_state['closed_histogram_epoch'])
            with c1:
                span_event=interactive_closed_histogram(closed,'loading_span_minutes',epoch,chart_renderer)
                st.caption('区间右端包含：0–15含0和15；后续如15–30表示>15且≤30。绿色≤45，红色>45；缺失/负数不入柱形。')
            with c2:
                life_event=interactive_closed_histogram(closed,'close_minutes',epoch,chart_renderer)
                st.caption('已扣非运作时间；绿色≤180、黄色>180且≤240、红色>240。右端包含，缺失/负数不入柱形。')
            with st.expander('📋 图表分段计数与渲染信息（备用核对）'):
                st.caption('图表只在当前统计视图可见时初始化，默认使用SVG。若浏览器显示异常，可切换Canvas或重建图表。')
                for metric in ['loading_span_minutes','close_minutes']:
                    st.write(CLOSED_HISTOGRAM_SPECS[metric]['title'])
                    counts=closed_histogram_counts(closed,metric)
                    st.dataframe(pd.DataFrame([{'分钟区间':bucket,'Trip数':count} for bucket,count in counts.items()]),hide_index=True,use_container_width=True)
                try:
                    from importlib.metadata import version
                    st.caption('组件版本：'+version('streamlit-echarts')+'；Streamlit版本：'+st.__version__+'；绘制：'+chart_renderer)
                except Exception:pass
            changed=consume_closed_histogram_events(st.session_state,[('loading_span_minutes',span_event),('close_minutes',life_event)])
            if changed:
                st.session_state['_histogram_ui_sync_pending']=True
                st.rerun()
            selection=st.session_state.get('closed_histogram_selection')
            table_rows=filter_closed_histogram_table(closed,selection)
            if selection:
                title=CLOSED_HISTOGRAM_SPECS[selection['metric']]['title']
                st.info(f"📊 当前柱形筛选：{title} · {selection['bucket']} 分钟 ｜ {len(table_rows)}/{len(closed)} 个已关车Trip")
                if table_rows.empty:st.warning('该分段在当前查询/筛选范围内没有信息行。清除柱形选择可恢复全量。')
            else:st.caption(f'📋 未选择柱形：显示当前范围全部 {len(closed)} 个已关车Trip（包括时差缺失或异常的记录）。')
            show_table(table_rows[['trip_id','trip_type','trip_create_date','trip_status_date','first_loading_date','final_loading_date','total_packages','loaded_packages','loading_span_minutes','packages_within_45','within_45_pct','raw_close_minutes','non_operating_minutes','close_minutes','lifecycle_assessment_level']])

        if monitor_view=='🔎 口径与数据质量':
            st.info('execution_stage严格由package_status映射；65=Picked、70=Packed、85=Loaded、90=Delivered。16/46日志只用于开始时间和员工定位，40日志用于交接口时间。')
            show_table(pd.DataFrame([{'package_status':k,'execution_stage':v} for k,v in PACKAGE_STATUS_LABELS.items()]))
            st.caption('交接数量、首件时间和45分钟统计仍以有效40日志为准，不把package_status=40当成交接。取消/待删除包裹不建议继续催操作；需主管核查Trip关联。')
            st.write('同Trolley推断仅在Trolley归属已知、同Trip、员工唯一时使用。附件没有未开始拣货包裹的Trolley分配字段，因此这些包裹无法可靠推断员工；不臆测。打包员也不按拣货员或同车自动推断。')
            st.write('Trip按订单应交接日期与路线筛选后取其全部包裹；无包裹不纳入。日志固定严格晚于所选订单起始日期前一天零点，并不晚于本次查询开始时业务时刻；保留不早于本Trip创建时间的条件。窗口外日志不参与计算，可能影响旧Trip的首件交接、员工归属和预警。每包裹取首个交接作为45分钟口径，最后扫描另行保留。')
            st.write('已关车分布图支持点击柱形筛选下方信息表。只启用最后一次选择的分段，再次点击同柱或清除选择恢复全量。未选择时保留缺失/异常记录；图表只分布有效非负分钟数。生命周期分箱围绕180/240新阈值，表格筛选不改变上方统计分母。')
            st.write('非运作时间按区间并集与Trip生命周期求交集后扣除：未关车终点为查询快照业务时间，已关车终点为关车状态时间。已关车仍不产生现场告警，历史表单独展示扣除后的生命周期判定。创建至关车均值/分布改用有效时间，同时保留原始时间与扣除分钟。')
            st.write('预警类型沿用原互斥逻辑：未关车且已有首件交接归为交接预警（严格>30/>45分钟）；未关车且尚无交接归为生命周期预警（严格>180/>240分钟）。Trip状态9不预警。已开始交接的Trip不额外叠加创建时间告警，以保持原有业务逻辑。首末45分钟达标与全部包裹交接完整性分别展示。')
            issues=[]
            for _,t in trips.iterrows():
                if t.trip_status==9 and t.loaded_packages<t.total_packages: issues.append((t.trip_id,'已关车但存在缺失交接日志'))
                if pd.notna(t.close_minutes) and t.close_minutes<0: issues.append((t.trip_id,'关车时间早于创建时间'))
            bad=df[(df.picking_date>snapshot)|(df.packing_date>snapshot)|(df.loading_date>snapshot)]
            for tid in bad.trip_id.unique(): issues.append((tid,'日志时间晚于业务时钟，请核对SYSDATE修正'))
            show_table(pd.DataFrame(issues,columns=['trip_id','数据质量问题']))
            st.caption('📌 跟进标记独立于数据库，保存在当前网页会话中，自动/强制查询刷新和锁定/解锁不清除标记。关闭网页、浏览器重新载入或重启工具可能重置会话；不跨用户共享。锁定期间时间标签不会后台自动跳动，可点击“更新标记时长”。')
            st.warning('当前筛选范围内历史统计，不是全库所有历史Trip。若要扩大范围，调整侧栏订单应交日期范围。重复扫描/退回再拣等复杂循环需业务核实，当前展示首个开始与最新操作员。')
        st.download_button('⬇️ 下载完整SQL（网页内）',build_monitor_sql_with_non_operating(applied_non_operating,applied_routes),file_name='trip_monitor.sql',mime='text/plain')
    dashboard()

if __name__=='__main__':
    if len(sys.argv)>1 and sys.argv[1]=='--db-worker': database_worker(*sys.argv[2:5])
    elif os.environ.get('TRIP_MONITOR_CHILD')=='1': run_app()
    else: launcher()
