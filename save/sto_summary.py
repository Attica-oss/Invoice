"""Compact STO cover, shared by Excel, PDF and Marimo."""
from datetime import date, datetime
from decimal import Decimal
from html import escape


def records(frame):
    if hasattr(frame, 'collect') and not hasattr(frame, 'to_dicts'):
        frame = frame.collect(background=False)
    if hasattr(frame, 'to_dicts'):
        return frame.to_dicts()
    if hasattr(frame, 'to_dict'):
        return frame.to_dict(orient='records')
    return list(frame)


def invoice_total(config):
    amounts = [Decimal(str(r['total'])) for r in records(config['service_df'])]
    if any(not x.is_finite() for x in amounts):
        raise ValueError('Invalid invoice total')
    return sum(amounts, Decimal('0'))


def short_date(v):
    if isinstance(v, str):
        v = datetime.fromisoformat(v)
    return v.strftime('%a %d/%m')


def number(v, places=0):
    if v is None or v == 0:
        return '-'
    if isinstance(v, str):
        return v
    return f'{v:,.{places}f}'


def cover_rows(c):
    collection = c.get('collection_moves', 0)
    delivery = c.get('delivery_moves', 0)
    return [
        ('Haulage:', 'Collection', number(collection), 'Move'),
        ('', 'Delivery', number(delivery), 'Move'),
        ('', 'Total Moves', number(collection + delivery), ''),
        ('', '', '', ''),
        ('Total Tonnage:', '', 'ERROR' if c.get('tonnage_mismatch') else number(c.get('total_tonnage'), 3), 'Tons'),
        ('Total Container Stuffed:', '', number(c.get('number_of_containers')), 'Containers'),
        ('Forklift Services:', '', number(c.get('forklift_hours'), 2).rstrip('0').rstrip('.') if c.get('forklift_hours') else '-', 'Hours'),
        ('Salt Operations:', '', number(c.get('salt_operations'), 3), 'Ton'),
    ]


def cover_html(c):
    def e(x): return escape(str(x))
    rows = ''.join(f'<tr><td>{e(a)}</td><td>{e(b)}</td><td>{e(v)}</td><td>{e(u)}</td></tr>' for a,b,v,u in cover_rows(c))
    total = f'$ {invoice_total(c):,.2f}' if c.get('pricing_ok', True) else 'Pending pricing review'
    return f'''<section class="sto-compact-cover" style="max-width:620px;margin:12px auto;border:1px solid #111;padding:8px 22px 20px;background:white;color:black;font:14px/1.5 Arial,sans-serif">
    <table style="width:100%;border-collapse:collapse;text-align:center;color:black"><tr><td style="text-align:right;width:40%">Date:</td><td>{short_date(c['start_date'])}</td><td>to</td><td>{short_date(c['end_date'])}</td></tr>
    <tr><td style="text-align:right">Vessel:</td><td colspan="3" style="background:#e2efda">{e(c['vessel'])}</td></tr>
    <tr><td style="text-align:right">Ship Owner/Operator:</td><td colspan="3" style="background:#e2efda;font-weight:bold">{e(c['customer'])}</td></tr>
    <tr><td style="text-align:right">STO Number</td><td colspan="3" style="background:#e2efda">{e(c['sto_number'])}</td></tr></table>
    <table style="width:100%;border-collapse:collapse;margin:16px 0 8px;color:black"><colgroup><col style="width:40%"><col style="width:25%"><col style="width:13%"><col></colgroup>{rows}</table>
    <div style="background:#e2efda;padding:2px 10px;width:fit-content;margin-left:8%;font-weight:bold">Total Invoice Value: &nbsp; {e(total)}</div>
    <style>.sto-compact-cover table:nth-of-type(2) td:first-child{{text-align:right}} .sto-compact-cover table:nth-of-type(2) td:nth-child(2){{text-align:center}} .sto-compact-cover table:nth-of-type(2) td:nth-child(3){{text-align:right}} .sto-compact-cover table:nth-of-type(2) td:last-child{{font-style:italic;padding-left:10px}} .sto-compact-cover table:nth-of-type(2) tr:nth-child(3) td:nth-child(2),.sto-compact-cover table:nth-of-type(2) tr:nth-child(3) td:nth-child(3){{border-top:3px double black}} </style></section>'''


def write_sto_summary_sheet(workbook, worksheet, config):
    """XlsxWriter cover only; no service breakdown on this sheet."""
    c = config
    w = worksheet
    base = {'font_name':'Arial','font_size':11,'valign':'vcenter'}
    label = workbook.add_format(base | {'align':'right'})
    center = workbook.add_format(base | {'align':'center'})
    green = workbook.add_format(base | {'bg_color':'#E2EFDA','align':'center'})
    bold = workbook.add_format(base | {'bg_color':'#E2EFDA','align':'center','bold':True,'font_size':13})
    unit = workbook.add_format(base | {'italic':True})
    value = workbook.add_format(base | {'align':'right','num_format':'#,##0.###;[Red](#,##0.###);"-"'})
    tons = workbook.add_format(base | {'align':'right','num_format':'#,##0.000;[Red](#,##0.000);"-"'})
    total = workbook.add_format(base | {'bg_color':'#E2EFDA','bold':True,'align':'right','num_format':'$ #,##0.00'})
    green_label = workbook.add_format(base | {'bg_color':'#E2EFDA','bold':True,'align':'right'})
    double = workbook.add_format(base | {'top':6,'align':'right','num_format':'#,##0;[Red](#,##0);"-"'})
    double_center = workbook.add_format(base | {'top':6,'align':'center'})
    border_formats = {k:workbook.add_format({'border':0,k:1}) for k in ('left','right','top','bottom')}
    w.hide_gridlines(2); w.set_zoom(90)
    for i,width in enumerate([3,30,16,5,12,14,3]): w.set_column(i,i,width)
    w.write('B2','Date:',label); w.write_string('C2',short_date(c['start_date']),center); w.write('D2','to',center); w.merge_range('E2:F2',short_date(c['end_date']),center)
    for row,key,title,fmt in [(2,'vessel','Vessel:',green),(3,'customer','Ship Owner/Operator:',bold),(4,'sto_number','STO Number',green)]:
        w.write(row,1,title,label); w.merge_range(row,2,row,5,'',fmt); w.write_string(row,2,str(c[key]),fmt); w.set_row(row,20 if row!=3 else 24)
    for row,key,title in [(6,'collection_moves','Collection'),(7,'delivery_moves','Delivery')]:
        if row==6: w.write(row,1,'Haulage:',label)
        w.write(row,2,title,center); w.write_number(row,4,float(c.get(key,0)),value); w.write(row,5,'Move',unit)
    w.write('C9','Total Moves',double_center); w.write_formula('E9','=SUM(E7:E8)',double,float(c.get('collection_moves',0)+c.get('delivery_moves',0)))
    for row,key,title,u,fmt in [(10,'total_tonnage','Total Tonnage:','Tons',tons),(11,'number_of_containers','Total Container Stuffed:','Containers',value),(12,'forklift_hours','Forklift Services:','Hours',value),(13,'salt_operations','Salt Operations:','Ton',tons)]:
        w.set_row(row,22); w.write(row,1,title,label); v=c.get(key)
        if key=='total_tonnage' and c.get('tonnage_mismatch'): w.write(row,2,'ERROR',value)
        elif v is None: w.write(row,2,'-',value)
        else: w.write_number(row,2,float(v),fmt)
        w.write(row,3,u,unit)
    w.merge_range('B16:C16','Total Invoice Value:',green_label); w.merge_range('D16:E16','',total); w.write_number('D16',float(invoice_total(c)),total)
    for col in range(7):
        w.write_blank(0,col,None,border_formats['top']); w.write_blank(17,col,None,border_formats['bottom'])
    for row in range(1,17):
        w.write_blank(row,0,None,border_formats['left']); w.write_blank(row,6,None,border_formats['right'])
    w.set_portrait(); w.set_paper(9); w.fit_to_pages(1,1); w.center_horizontally(); w.print_area('A1:G18'); w.set_margins(.3,.3,.4,.4)
