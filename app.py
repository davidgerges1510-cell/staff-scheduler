from flask import Flask, render_template, request, jsonify, session, redirect, url_for, send_file, g
from flask_sqlalchemy import SQLAlchemy
from werkzeug.security import generate_password_hash, check_password_hash
from datetime import datetime, date, timedelta
from functools import wraps
import calendar, os, threading, smtplib, json
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText

app = Flask(__name__)
app.secret_key = os.environ.get('SECRET_KEY') or os.urandom(32).hex()
app.config.update(SESSION_COOKIE_HTTPONLY=True, SESSION_COOKIE_SAMESITE='Lax',
                  SESSION_COOKIE_SECURE=bool(os.environ.get('RENDER')),
                  PERMANENT_SESSION_LIFETIME=timedelta(days=30))

# ── Database: use PostgreSQL on Render, SQLite locally ─────────────────────────
basedir = os.path.abspath(os.path.dirname(__file__))
_db_url = os.environ.get('DATABASE_URL', '')
if _db_url.startswith('postgres://'):          # Render gives old-style prefix
    _db_url = _db_url.replace('postgres://', 'postgresql://', 1)
if _db_url.startswith('postgresql+psycopg://'):  # psycopg3 URL → fall back to psycopg2 if v3 missing
    try:
        import psycopg  # noqa: F401
    except ImportError:
        _db_url = _db_url.replace('postgresql+psycopg://', 'postgresql://', 1)
if not _db_url:
    os.makedirs(os.path.join(basedir, 'instance'), exist_ok=True)
    _db_url = 'sqlite:///' + os.path.join(basedir, 'instance', 'scheduler.db')

app.config['SQLALCHEMY_DATABASE_URI'] = _db_url
app.config['SQLALCHEMY_TRACK_MODIFICATIONS'] = False
app.config['SQLALCHEMY_ENGINE_OPTIONS'] = {
    'pool_pre_ping': True,
    'pool_recycle':  300,
}
db = SQLAlchemy(app)

# ─────────────────────────────────────────────
# CONSTANTS
# ─────────────────────────────────────────────
SHIFTS = {
    'D':   {'name': 'Day',              'icon': '☀️',  'bg': '#c6f6d5', 'color': '#276749'},
    'N':   {'name': 'Night',            'icon': '🌙',  'bg': '#e9d8fd', 'color': '#553c9a'},
    'DSS': {'name': 'Day Senior',       'icon': '☀️⭐','bg': '#f0fff4', 'color': '#22543d'},
    'NSS': {'name': 'Night Senior',     'icon': '🌙⭐','bg': '#faf5ff', 'color': '#322659'},
    'DS':  {'name': 'Day Trainee',      'icon': '🌤️', 'bg': '#fefcbf', 'color': '#744210'},
    'NS':  {'name': 'Night Trainee',    'icon': '🌛',  'bg': '#e9d8fd', 'color': '#44337a'},
    'BL':  {'name': 'Sick Leave',       'icon': '🤒',  'bg': '#fed7d7', 'color': '#9b2c2c'},
    'OO':  {'name': 'Vacation',         'icon': '✈️',  'bg': '#bee3f8', 'color': '#2a4365'},
    'OS':  {'name': 'Vacation Unpaid',  'icon': '🏠',  'bg': '#fffbeb', 'color': '#744210'},
    'DOF': {'name': 'Day Off',          'icon': '😴',  'bg': '#f7fafc', 'color': '#718096'},
}
LEAVE_TYPES = {'annual': 'Annual Leave', 'sick': 'Sick Leave', 'personal': 'Personal Leave', 'unpaid': 'Unpaid Leave'}
SHIFT_PATTERNS = [
    ['D','N','DOF','D','N','DOF','D'],
    ['N','DOF','D','N','DOF','D','N'],
    ['DOF','D','N','DOF','D','N','DOF'],
    ['D','D','N','DOF','D','N','DOF'],
]
COLORS = ['#e53e3e','#dd6b20','#d69e2e','#38a169','#3182ce','#805ad5',
          '#d53f8c','#319795','#2d3748','#c05621','#276749','#6b46c1']
MONTHS = ['January','February','March','April','May','June',
          'July','August','September','October','November','December']

# ─────────────────────────────────────────────
# MODELS
# ─────────────────────────────────────────────
class User(db.Model):
    id           = db.Column(db.Integer, primary_key=True)
    name         = db.Column(db.String(100), nullable=False)
    username     = db.Column(db.String(50), unique=True, nullable=False)
    email        = db.Column(db.String(120), default='')
    password_hash= db.Column(db.String(256))
    role         = db.Column(db.String(20), default='employee')
    department   = db.Column(db.String(100), default='')
    location     = db.Column(db.String(100), default='')
    office       = db.Column(db.String(100), default='')
    phone        = db.Column(db.String(50), default='')
    color        = db.Column(db.String(20), default='#3182ce')
    vac_days     = db.Column(db.Integer, default=21)
    sick_days    = db.Column(db.Integer, default=14)
    shift_pattern= db.Column(db.Integer, default=0)
    day_hours    = db.Column(db.Float, default=12.0)
    night_hours  = db.Column(db.Float, default=12.0)
    sort_order   = db.Column(db.Integer, default=0)
    ntfy_topic      = db.Column(db.String(100), default='')
    telegram_chat_id = db.Column(db.String(50), default='')
    is_active    = db.Column(db.Boolean, default=True)
    created_at   = db.Column(db.DateTime, default=datetime.utcnow)

    requests      = db.relationship('Request', foreign_keys='Request.user_id',
                                    backref='user', cascade='all, delete-orphan')
    notifications = db.relationship('Notification', backref='user', cascade='all, delete-orphan')
    schedules     = db.relationship('Schedule', backref='user', cascade='all, delete-orphan')

    def set_password(self, pw):
        self.password_hash = generate_password_hash(pw) if pw else None

    def check_password(self, pw):
        if not self.password_hash or not pw:
            return False   # empty passwords are never accepted
        return check_password_hash(self.password_hash, pw)

    def initials(self):
        return ''.join(p[0].upper() for p in self.name.strip().split()[:2])

    def to_dict(self):
        return dict(id=self.id, name=self.name, username=self.username,
                    email=self.email or '', role=self.role,
                    department=self.department or '', location=self.location or '',
                    office=self.office or '', phone=self.phone or '',
                    color=self.color, vac_days=self.vac_days, sick_days=self.sick_days,
                    day_hours=self.day_hours or 12.0, night_hours=self.night_hours or 12.0,
                    sort_order=self.sort_order or 0,
                    ntfy_topic=self.ntfy_topic or '',
                    telegram_chat_id=self.telegram_chat_id or '',
                    initials=self.initials())


class Schedule(db.Model):
    id         = db.Column(db.Integer, primary_key=True)
    user_id    = db.Column(db.Integer, db.ForeignKey('user.id', ondelete='CASCADE'), nullable=False)
    year       = db.Column(db.Integer, nullable=False)
    month      = db.Column(db.Integer, nullable=False)
    day        = db.Column(db.Integer, nullable=False)
    shift_code = db.Column(db.String(10), default='DOF')
    hours      = db.Column(db.Float, nullable=True)   # custom hours override
    color      = db.Column(db.String(20), nullable=True)  # cell background from Google Sheet
    text_color = db.Column(db.String(20), nullable=True)  # cell text colour from Google Sheet
    __table_args__ = (db.UniqueConstraint('user_id', 'year', 'month', 'day'),)


class Request(db.Model):
    id               = db.Column(db.Integer, primary_key=True)
    type             = db.Column(db.String(20), nullable=False)   # leave | swap | draft
    user_id          = db.Column(db.Integer, db.ForeignKey('user.id', ondelete='CASCADE'), nullable=False)
    # leave
    leave_type       = db.Column(db.String(20))
    start_date       = db.Column(db.Date)
    end_date         = db.Column(db.Date)
    days_count       = db.Column(db.Integer)
    # swap
    target_user_id   = db.Column(db.Integer, db.ForeignKey('user.id'))
    swap_date        = db.Column(db.Date)
    user_shift       = db.Column(db.String(10))
    target_shift     = db.Column(db.String(10))
    # draft
    draft_date       = db.Column(db.Date)
    proposed_shift   = db.Column(db.String(10))
    current_shift_code = db.Column(db.String(10))
    # common
    reason           = db.Column(db.Text, default='')
    status           = db.Column(db.String(20), default='pending')
    admin_note       = db.Column(db.Text, default='')
    created_at       = db.Column(db.DateTime, default=datetime.utcnow)
    updated_at       = db.Column(db.DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)
    target_user      = db.relationship('User', foreign_keys=[target_user_id])

    def to_dict(self):
        u = self.user
        tu = self.target_user
        return dict(
            id=self.id, type=self.type, status=self.status,
            user_id=self.user_id, user_name=u.name if u else '',
            user_initials=u.initials() if u else '', user_color=u.color if u else '#888',
            leave_type=self.leave_type or '', days_count=self.days_count or 0,
            start_date=str(self.start_date) if self.start_date else '',
            end_date=str(self.end_date) if self.end_date else '',
            target_user_id=self.target_user_id, target_user_name=tu.name if tu else '',
            swap_date=str(self.swap_date) if self.swap_date else '',
            user_shift=self.user_shift or '', target_shift=self.target_shift or '',
            draft_date=str(self.draft_date) if self.draft_date else '',
            proposed_shift=self.proposed_shift or '',
            current_shift_code=self.current_shift_code or '',
            reason=self.reason or '', admin_note=self.admin_note or '',
            created_at=self.created_at.strftime('%Y-%m-%d %H:%M') if self.created_at else '',
        )


class Notification(db.Model):
    id         = db.Column(db.Integer, primary_key=True)
    user_id    = db.Column(db.Integer, db.ForeignKey('user.id', ondelete='CASCADE'), nullable=False)
    type       = db.Column(db.String(20), default='info')
    message    = db.Column(db.Text, nullable=False)
    is_read    = db.Column(db.Boolean, default=False)
    created_at = db.Column(db.DateTime, default=datetime.utcnow)

    def to_dict(self):
        return dict(id=self.id, type=self.type, message=self.message,
                    is_read=self.is_read,
                    created_at=self.created_at.strftime('%Y-%m-%d %H:%M'))


class AppSettings(db.Model):
    id    = db.Column(db.Integer, primary_key=True)
    key   = db.Column(db.String(50), unique=True, nullable=False)
    value = db.Column(db.Text, default='')

    @staticmethod
    def get(key, default=''):
        s = AppSettings.query.filter_by(key=key).first()
        return s.value if s else default

    @staticmethod
    def put(key, value):
        s = AppSettings.query.filter_by(key=key).first()
        if s:
            s.value = str(value)
        else:
            db.session.add(AppSettings(key=key, value=str(value)))
        db.session.commit()

# ─────────────────────────────────────────────
# HELPERS
# ─────────────────────────────────────────────
def login_required(f):
    @wraps(f)
    def wrapper(*a, **kw):
        if 'user_id' not in session:
            if request.is_json:
                return jsonify(error='Not authenticated'), 401
            return redirect(url_for('login'))
        u = current_user()
        if not u:
            session.clear()
            if request.is_json:
                return jsonify(error='Not authenticated'), 401
            return redirect(url_for('login'))
        return f(*a, **kw)
    return wrapper

def admin_required(f):
    @wraps(f)
    def wrapper(*a, **kw):
        if 'user_id' not in session:
            return jsonify(error='Not authenticated'), 401
        u = db.session.get(User, session['user_id'])
        if not u or u.role != 'admin':
            return jsonify(error='Admin only'), 403
        return f(*a, **kw)
    return wrapper

def current_user():
    uid = session.get('user_id')
    return db.session.get(User, uid) if uid else None

def ensure_schedule(user, year, month):
    """No longer auto-fills schedule — empty days stay blank."""
    pass  # schedule cells are blank until explicitly set or imported
    db.session.commit()

def add_notification(user_id, ntype, message):
    db.session.add(Notification(user_id=user_id, type=ntype, message=message))
    db.session.commit()

def notify_user(u, title, message, ntype='info', email=True, buttons=None):
    """In-app + email + Telegram + ntfy for one user (whatever they have set up)."""
    if not u: return
    db.session.add(Notification(user_id=u.id, type=ntype, message=f'{title} — {message}'))
    db.session.commit()
    if email and u.email:
        send_email_async(u.email, title,
            f'<div style="font-family:Arial,sans-serif;font-size:14px;max-width:560px">'
            f'<div style="background:linear-gradient(135deg,#1a9e9e,#4A6FA5);padding:18px;border-radius:12px 12px 0 0;color:#fff;font-weight:700">{title}</div>'
            f'<div style="padding:18px;background:#f9fafb;border:1px solid #e2e8f0"><p>Hi {u.name},</p><p>{message}</p>'
            f'<p style="color:#718096;font-size:12px">Open the Staff Scheduler for details.</p></div></div>')
    if getattr(u, 'telegram_chat_id', ''):
        send_telegram_notification(title, message, chat_id=u.telegram_chat_id, buttons=buttons)
    if getattr(u, 'ntfy_topic', ''):
        def _p(topic=u.ntfy_topic):
            try:
                import urllib.request as _ur, base64 as _b
                _ur.urlopen(_ur.Request(f'https://ntfy.sh/{topic}', data=message.encode('utf-8'), method='POST',
                    headers={'Title': '=?UTF-8?B?' + _b.b64encode(title.encode()).decode() + '?=', 'Tags': 'bell'}), timeout=8)
            except Exception as e:
                print(f'[PUSH USER ERROR] {e}')
        threading.Thread(target=_p, daemon=True).start()

def tg_token():
    return os.environ.get('TELEGRAM_BOT_TOKEN', '') or AppSettings.get('telegram_bot_token', '')

def tg_admin_chat():
    adm = User.query.filter_by(role='admin').first()
    return (adm.telegram_chat_id if adm and adm.telegram_chat_id else '') or os.environ.get('TELEGRAM_CHAT_ID', '')

def tg_api(method, params, token=None):
    import urllib.request as _ur, urllib.parse as _up
    token = token or tg_token()
    if not token: return dict(ok=False, description='No bot token')
    data = _up.urlencode(params).encode()
    try:
        r = _ur.urlopen(_ur.Request(f'https://api.telegram.org/bot{token}/{method}', data=data), timeout=15)
        return json.loads(r.read().decode('utf-8'))
    except Exception as e:
        try: return json.loads(e.read().decode('utf-8'))
        except Exception: return dict(ok=False, description=str(e))

def send_telegram_notification(title, message, chat_id=None, buttons=None):
    """Send a Telegram message (to the admin by default). buttons: [(label, callback_data), ...]"""
    try:
        token = tg_token()
        cid   = chat_id or tg_admin_chat()
    except Exception:
        token, cid = os.environ.get('TELEGRAM_BOT_TOKEN', ''), chat_id or os.environ.get('TELEGRAM_CHAT_ID', '')
    if not token or not cid:
        return
    def _send():
        p = {'chat_id': cid, 'text': f'{title}\n{message}'}
        if buttons:
            p['reply_markup'] = json.dumps({'inline_keyboard': [[{'text': t, 'callback_data': d} for t, d in buttons]]})
        res = tg_api('sendMessage', p, token)
        print(f"[TELEGRAM {'OK' if res.get('ok') else 'ERROR'}] {cid}: {title} {'' if res.get('ok') else res.get('description')}")
    threading.Thread(target=_send, daemon=True).start()

def send_push_notification(title, message, priority='default'):
    """Send push notification via ntfy.sh"""
    def _push():
        with app.app_context():
            try:
                topic = AppSettings.get('ntfy_topic', '') or os.environ.get('NTFY_TOPIC', '')
                if not topic: return
                import urllib.request as _ur
                url = f'https://ntfy.sh/{topic}'
                req = _ur.Request(url, data=message.encode('utf-8'),
                                  method='POST',
                                  headers={
                                      'Title': '=?UTF-8?B?' + __import__('base64').b64encode(title.encode('utf-8')).decode() + '?=',
                                      'Priority': '3',
                                      'Tags': 'bell'
                                  })
                _ur.urlopen(req, timeout=8)
            except Exception as e:
                print(f'[PUSH ERROR] {e}')
    threading.Thread(target=_push, daemon=True).start()

def send_via_script(to_email, subject, html_body):
    """Send through the Google Apps Script (MailApp) — works on Render's free plan, which blocks SMTP."""
    url = AppSettings.get('gsheet_write_url', '')
    if not url or not to_email: return None
    import urllib.request as _ur
    body = json.dumps(dict(secret=AppSettings.get('gsheet_write_secret', ''), action='mail', to=to_email,
                           subject=subject, html=html_body, name=AppSettings.get('from_name', 'Staff Scheduler'))).encode('utf-8')
    try:
        r = _ur.urlopen(_ur.Request(url, data=body, headers={'Content-Type': 'application/json'}, method='POST'), timeout=30)
        res = json.loads(r.read().decode('utf-8') or '{}')
    except Exception as e:
        res = dict(ok=False, error=str(e))
    print(f'[EMAIL via Google] {to_email}: {res}')
    return res

def send_email_sync(to_email, subject, html_body):
    """Send email synchronously (used for notifications)."""
    try:
        enabled   = AppSettings.get('email_enabled', 'false') == 'true'
        if not enabled or not to_email:
            return
        if AppSettings.get('gsheet_write_url', ''):
            send_via_script(to_email, subject, html_body); return
        smtp_srv  = AppSettings.get('smtp_server', 'smtp.gmail.com')
        smtp_port = int(AppSettings.get('smtp_port', '587'))
        smtp_user = AppSettings.get('smtp_user', '')
        smtp_pass = os.environ.get('SMTP_PASS') or AppSettings.get('smtp_pass', '')
        from_name = AppSettings.get('from_name', 'Staff Scheduler')
        if not smtp_user:
            return
        msg = MIMEMultipart('alternative')
        msg['Subject'] = subject
        msg['From']    = f'{from_name} <{smtp_user}>'
        msg['To']      = to_email
        msg.attach(MIMEText(html_body, 'html', 'utf-8'))
        with smtplib.SMTP(smtp_srv, smtp_port) as srv:
            srv.ehlo(); srv.starttls(); srv.ehlo()
            srv.login(smtp_user, smtp_pass)
            srv.sendmail(smtp_user, to_email, msg.as_string())
        print(f'[EMAIL OK] Sent to {to_email}')
    except Exception as e:
        print(f'[EMAIL ERROR] {e}')

def send_email_async(to_email, subject, html_body):
    def _send():
        with app.app_context():
            try:
                enabled   = AppSettings.get('email_enabled', 'false') == 'true'
                if not enabled or not to_email:
                    return
                if AppSettings.get('gsheet_write_url', ''):
                    send_via_script(to_email, subject, html_body); return
                smtp_srv  = AppSettings.get('smtp_server', 'smtp.gmail.com')
                smtp_port = int(AppSettings.get('smtp_port', '587'))
                smtp_user = AppSettings.get('smtp_user', '')
                smtp_pass = os.environ.get('SMTP_PASS') or AppSettings.get('smtp_pass', '')
                from_name = AppSettings.get('from_name', 'Staff Scheduler')
                if not smtp_user:
                    return
                msg = MIMEMultipart('alternative')
                msg['Subject'] = subject
                msg['From']    = f'{from_name} <{smtp_user}>'
                msg['To']      = to_email
                msg.attach(MIMEText(html_body, 'html', 'utf-8'))
                with smtplib.SMTP(smtp_srv, smtp_port) as srv:
                    srv.ehlo(); srv.starttls(); srv.ehlo()
                    srv.login(smtp_user, smtp_pass)
                    srv.sendmail(smtp_user, to_email, msg.as_string())
                print(f'[EMAIL OK] Sent to {to_email}')
            except Exception as e:
                print(f'[EMAIL ERROR] {e}')
    threading.Thread(target=_send, daemon=True).start()

def notify_admin_new_request(emp, req):
    """Send email + push notification to admin when employee submits a new request."""
    admin = User.query.filter_by(role='admin').first()
    type_map = {'leave': '✈️ Leave Request', 'swap': '🔄 Swap Request', 'draft': '✏️ Schedule Proposal'}
    rtype = type_map.get(req.type, req.type.capitalize())
    if req.type == 'leave':
        lt     = LEAVE_TYPES.get(req.leave_type, req.leave_type or 'Leave')
        detail = f'{lt} — {req.start_date} → {req.end_date} ({req.days_count} days)'
    elif req.type == 'swap':
        tu     = db.session.get(User, req.target_user_id)
        detail = f'Swap with {tu.name if tu else "?"} on {req.swap_date}'
    else:
        sh     = SHIFTS.get(req.proposed_shift, {}).get('name', req.proposed_shift)
        detail = f'Proposal: {sh} on {req.draft_date}'

    # Telegram notification
    if req.type == 'swap':
        detail += ' — 🤝 both agreed'
    send_telegram_notification(
        title   = f'⏳ طلب جديد — {emp.name}',
        message = detail + (f'\nReason: {req.reason}' if req.reason else ''),
        buttons = [('✅ Approve', f'adm:{req.id}:1'), ('❌ Reject', f'adm:{req.id}:0')] if req.status == 'pending' else None
    )

    # Push notification (ntfy.sh)
    send_push_notification(
        title   = f'⏳ New request — {emp.name}',
        message = detail,
        priority= 'high'
    )

    # Email to admin — use admin profile email or fallback to smtp_user
    admin_email = (admin.email if admin and admin.email else '') or AppSettings.get('smtp_user', '')
    if not admin_email: return
    subj = f'⏳ New {rtype} — {emp.name}'
    html = f"""
    <div style="font-family:Arial,sans-serif;max-width:600px;margin:0 auto">
      <div style="background:linear-gradient(135deg,#1a9e9e,#4A6FA5);padding:24px;border-radius:12px 12px 0 0">
        <h2 style="color:#fff;margin:0">⏳ New Request Submitted</h2>
      </div>
      <div style="padding:24px;background:#f9fafb;border:1px solid #e2e8f0">
        <table style="width:100%;border-collapse:collapse;font-size:13px">
          <tr><td style="padding:6px 0;color:#718096;width:40%">Employee</td><td style="font-weight:600">{emp.name}</td></tr>
          <tr><td style="padding:6px 0;color:#718096">Type</td><td>{rtype}</td></tr>
          <tr><td style="padding:6px 0;color:#718096">Details</td><td>{detail}</td></tr>
          <tr><td style="padding:6px 0;color:#718096">Reason</td><td>{req.reason or '—'}</td></tr>
          <tr><td style="padding:6px 0;color:#718096">Submitted</td><td>{datetime.utcnow().strftime('%Y-%m-%d %H:%M')} UTC</td></tr>
        </table>
        <p style="margin-top:16px;font-size:13px;color:#4a5568">Please log in to the system to review and approve or reject this request.</p>
      </div>
    </div>"""
    send_email_async(admin_email, subj, html)

def notify_and_email(emp, req, admin_note=''):
    ok   = req.status == 'approved'
    icon = '✅' if ok else '❌'
    word = 'APPROVED' if ok else 'REJECTED'

    if req.type == 'leave':
        lt  = LEAVE_TYPES.get(req.leave_type, req.leave_type or 'Leave')
        msg = f"{icon} Your {lt} request ({req.days_count} days, {req.start_date} → {req.end_date}) was {word}."
        subj = f"Leave Request {word} — {lt}"
    elif req.type == 'swap':
        msg  = f"{icon} Your shift swap request on {req.swap_date} was {word}."
        subj = f"Swap Request {word}"
    else:
        sh  = SHIFTS.get(req.proposed_shift, {}).get('name', req.proposed_shift)
        msg = f"{icon} Your schedule proposal ({sh}) on {req.draft_date} was {word}."
        subj = f"Schedule Proposal {word}"

    if admin_note:
        msg += f' Note: {admin_note}'

    add_notification(emp.id, 'approved' if ok else 'rejected', msg)

    # Push notification to employee if they have ntfy topic
    if getattr(emp, 'ntfy_topic', ''):
        try:
            import urllib.request as _ur
            url = f'https://ntfy.sh/{emp.ntfy_topic}'
            _req = _ur.Request(url, data=msg.encode('utf-8'),
                               method='POST',
                               headers={'Title': f'Request {word}', 'Priority': '3', 'Tags': 'bell'})
            _ur.urlopen(_req, timeout=8)
        except Exception as e:
            print(f'[PUSH EMP ERROR] {e}')

    # Build HTML email
    bal_vac  = max(0, emp.vac_days  - Schedule.query.filter_by(user_id=emp.id, shift_code='OO').count())
    bal_sick = max(0, emp.sick_days - Schedule.query.filter_by(user_id=emp.id, shift_code='BL').count())
    color    = '#38a169' if ok else '#e53e3e'

    html = f"""
    <div style="font-family:Arial,sans-serif;max-width:600px;margin:0 auto">
      <div style="background:linear-gradient(135deg,#1a9e9e,#4A6FA5);padding:24px;border-radius:12px 12px 0 0">
        <h2 style="color:#fff;margin:0">Staff Scheduler — Request {word}</h2>
      </div>
      <div style="padding:24px;background:#f9fafb;border:1px solid #e2e8f0">
        <p style="font-size:16px;color:{color};font-weight:700">{icon} Request {word}</p>
        <table style="width:100%;border-collapse:collapse;font-size:13px">
          <tr><td style="padding:6px 0;color:#718096">Employee</td><td style="font-weight:600">{emp.name}</td></tr>
          <tr><td style="padding:6px 0;color:#718096">Type</td><td>{req.type.capitalize()}</td></tr>
          {'<tr><td style="padding:6px 0;color:#718096">Leave Type</td><td>'+LEAVE_TYPES.get(req.leave_type,req.leave_type or '')+'</td></tr>' if req.type=='leave' else ''}
          {'<tr><td style="padding:6px 0;color:#718096">Dates</td><td>'+str(req.start_date)+' → '+str(req.end_date)+' ('+str(req.days_count)+' days)</td></tr>' if req.type=='leave' else ''}
          {'<tr><td style="padding:6px 0;color:#718096">Date</td><td>'+str(req.swap_date or req.draft_date)+'</td></tr>' if req.type in ('swap','draft') else ''}
          <tr><td style="padding:6px 0;color:#718096">Reason</td><td>{req.reason or '—'}</td></tr>
          <tr><td style="padding:6px 0;color:#718096">Decision</td><td style="color:{color};font-weight:700">{word} on {datetime.utcnow().strftime('%Y-%m-%d %H:%M')}</td></tr>
          {'<tr><td style="padding:6px 0;color:#718096">Admin Note</td><td style="font-style:italic">'+admin_note+'</td></tr>' if admin_note else ''}
        </table>
        <hr style="margin:16px 0;border:none;border-top:1px solid #e2e8f0">
        <p style="font-size:12px;color:#718096">Remaining Balance — Annual: <b>{bal_vac} days</b> | Sick: <b>{bal_sick} days</b></p>
      </div>
    </div>"""
    send_email_async(emp.email, subj, html)

    # Telegram notification to employee
    if getattr(emp, 'telegram_chat_id', ''):
        send_telegram_notification(
            title   = f'{icon} طلبك {word}',
            message = msg,
            chat_id = emp.telegram_chat_id
        )

# ─────────────────────────────────────────────
# AUTH ROUTES
# ─────────────────────────────────────────────
@app.route('/telegram-webhook', methods=['POST'])
def telegram_webhook():
    """/start <code> links this Telegram chat to the user who clicked "Connect Telegram"."""
    try:
        sec = AppSettings.get('telegram_webhook_secret', '')
        if sec and request.headers.get('X-Telegram-Bot-Api-Secret-Token', '') != sec:
            return jsonify(ok=False), 403
        data    = request.get_json(silent=True) or {}
        cq = data.get('callback_query')
        if cq:
            return _tg_button(cq)
        message = data.get('message') or {}
        text    = (message.get('text') or '').strip()
        chat_id = str((message.get('chat') or {}).get('id', ''))
        if not chat_id:
            return jsonify(ok=True)
        share_kb = json.dumps({'keyboard': [[{'text': '📱 مشاركة رقمي / Share my phone number', 'request_contact': True}]],
                               'resize_keyboard': True, 'one_time_keyboard': True})
        contact = message.get('contact')
        if contact:
            # match the shared phone number with the phone saved in Employees
            if str(contact.get('user_id', '')) != str((message.get('from') or {}).get('id', '')):
                tg_api('sendMessage', {'chat_id': chat_id, 'text': '⚠️ شارك رقمك إنت، مش رقم حدا تاني.', 'reply_markup': share_kb})
                return jsonify(ok=True)
            digits = ''.join(ch for ch in str(contact.get('phone_number', '')) if ch.isdigit())
            u = None
            if len(digits) >= 7:
                for cand in User.query.filter_by(is_active=True).all():
                    pd = ''.join(ch for ch in (cand.phone or '') if ch.isdigit())
                    if len(pd) >= 7 and (pd[-9:] == digits[-9:]):
                        u = cand; break
            if u:
                u.telegram_chat_id = chat_id; db.session.commit()
                tg_api('sendMessage', {'chat_id': chat_id, 'reply_markup': json.dumps({'remove_keyboard': True}),
                       'text': f'✅ تم الربط! أهلاً {u.name}.\nمن هلأ رح توصلك إشعارات الجدول والطلبات هون.'})
            else:
                tg_api('sendMessage', {'chat_id': chat_id, 'reply_markup': json.dumps({'remove_keyboard': True}),
                       'text': f'⚠️ رقمك (+{digits}) مش مسجّل بالـ Staff Scheduler. اطلب من المشرف يضيف رقمك بصفحتك، وبعدين ابعت /start مرة تانية.'})
            return jsonify(ok=True)
        if not text.startswith('/start'):
            return jsonify(ok=True)
        code = text[6:].strip()
        uid  = AppSettings.get(f'tglink_{code}', '') if code else ''
        u    = db.session.get(User, int(uid)) if uid.isdigit() else None
        if u:
            u.telegram_chat_id = chat_id
            AppSettings.query.filter_by(key=f'tglink_{code}').delete()
            db.session.commit()
            tg_api('sendMessage', {'chat_id': chat_id, 'text': f'✅ تم الربط! أهلاً {u.name}.\nمن هلأ رح توصلك إشعارات الجدول والطلبات هون.'})
        else:
            tg_api('sendMessage', {'chat_id': chat_id, 'reply_markup': share_kb,
                   'text': '👋 أهلاً! اكبس الزر تحت لتشارك رقمك، وبينربط حسابك بالـ Staff Scheduler لحاله.'})
    except Exception as e:
        db.session.rollback()
        print(f'[WEBHOOK ERROR] {e}')
    return jsonify(ok=True)

def _tg_button(cq):
    """Accept / decline / approve / reject straight from the Telegram message."""
    chat = str(((cq.get('message') or {}).get('chat') or {}).get('id', ''))
    mid  = (cq.get('message') or {}).get('message_id')
    old_text = (cq.get('message') or {}).get('text', '')
    def answer(msg, done=None):
        tg_api('answerCallbackQuery', {'callback_query_id': cq.get('id'), 'text': msg})
        if done and mid:
            tg_api('editMessageText', {'chat_id': chat, 'message_id': mid, 'text': old_text + '\n\n' + done})
        return jsonify(ok=True)
    try:
        kind, rid, yes = (cq.get('data') or '').split(':')
        req = db.session.get(Request, int(rid)); yes = yes == '1'
    except Exception:
        return answer('Unknown action')
    u = User.query.filter_by(telegram_chat_id=chat, is_active=True).first()
    if not u and chat and chat == os.environ.get('TELEGRAM_CHAT_ID', ''):
        u = User.query.filter_by(role='admin').first()          # the manager's chat from Render settings
        if u and not u.telegram_chat_id:
            u.telegram_chat_id = chat; db.session.commit()
    if not u:
        return answer('Your Telegram is not linked to the Staff Scheduler.')
    g.actor = u; g.via_tg = True
    if not req:
        return answer('This request no longer exists.', 'ℹ️ هالطلب انمحى')
    labels = {'approved': '✅ انقبل من قبل', 'rejected': '❌ انرفض من قبل', 'declined': '🚫 الزميل رفضه',
              'pending': '⏳ بانتظار موافقة المدير', 'awaiting_peer': '⏳ بانتظار الزميل'}
    if (kind == 'adm' and req.status != 'pending') or (kind == 'peer' and req.status != 'awaiting_peer'):
        return answer('Already handled: ' + req.status, labels.get(req.status, req.status))
    if kind == 'peer':
        err = apply_peer(req, u, yes)
        return answer(err) if err else answer('Done', '✅ وافقت — انبعت للمدير للموافقة' if yes else '❌ رفضت التبديل')
    if kind == 'adm':
        if u.role != 'admin':
            return answer('Only the manager can do this.')
        err = apply_approval(req) if yes else apply_rejection(req)
        return answer(err) if err else answer('Done', '✅ تمت الموافقة — انضاف عالجدول والشيت' if yes else '❌ انرفض الطلب')
    return answer('Unknown action')

@app.route('/api/telegram/link', methods=['POST'])
@login_required
def api_telegram_link():
    import secrets
    u = current_user()
    if not tg_token(): return jsonify(ok=False, error='Telegram bot is not set up yet — ask your manager.'), 400
    bot = AppSettings.get('telegram_bot_username', '')
    if not bot:
        me = tg_api('getMe', {})
        bot = (me.get('result') or {}).get('username', '')
        if bot: AppSettings.put('telegram_bot_username', bot)
    if not bot: return jsonify(ok=False, error='Could not reach the Telegram bot.'), 502
    code = secrets.token_urlsafe(9).replace('-', 'x').replace('_', 'y')
    AppSettings.put(f'tglink_{code}', str(u.id))
    return jsonify(ok=True, url=f'https://t.me/{bot}?start={code}', bot=bot)

@app.route('/api/telegram/unlink', methods=['POST'])
@login_required
def api_telegram_unlink():
    u = current_user(); u.telegram_chat_id = ''; db.session.commit()
    return jsonify(ok=True)

@app.route('/api/telegram/status')
@login_required
def api_telegram_status():
    u = current_user()
    d = dict(connected=bool(u.telegram_chat_id), configured=bool(tg_token()),
             bot=AppSettings.get('telegram_bot_username', ''))
    if u.role == 'admin':
        d['token_from_env'] = bool(os.environ.get('TELEGRAM_BOT_TOKEN'))
        d['linked'] = [x.name for x in User.query.filter(User.role == 'employee', User.is_active == True,
                                                         User.telegram_chat_id != '', User.telegram_chat_id != None).all()]
        d['not_linked'] = [x.name for x in User.query.filter_by(role='employee', is_active=True).all()
                           if not x.telegram_chat_id]
        if tg_token():
            wi = (tg_api('getWebhookInfo', {}) or {}).get('result') or {}
            d['webhook'] = dict(url=wi.get('url', ''), pending=wi.get('pending_update_count', 0),
                                last_error=wi.get('last_error_message', ''),
                                last_error_at=wi.get('last_error_date', 0))
    return jsonify(d)

@app.route('/api/telegram/setup', methods=['POST'])
@admin_required
def api_telegram_setup():
    """Save the bot token (if given) and point the bot's webhook at this app."""
    import secrets
    tok = ((request.get_json() or {}).get('token') or '').strip()
    if tok and not tok.startswith('••'):
        AppSettings.put('telegram_bot_token', tok)
    token = tg_token()
    if not token: return jsonify(ok=False, error='Paste the bot token from @BotFather first.'), 400
    me = tg_api('getMe', {}, token)
    if not me.get('ok'): return jsonify(ok=False, error='Telegram rejected the token: ' + str(me.get('description'))), 400
    bot = me['result'].get('username', '')
    AppSettings.put('telegram_bot_username', bot)
    sec = secrets.token_urlsafe(24); AppSettings.put('telegram_webhook_secret', sec)
    base = request.host_url.rstrip('/')
    if os.environ.get('RENDER'): base = base.replace('http://', 'https://')
    wh = tg_api('setWebhook', {'url': base + '/telegram-webhook', 'secret_token': sec,
                               'allowed_updates': '["message","callback_query"]'}, token)
    if not wh.get('ok'): return jsonify(ok=False, error='Webhook failed: ' + str(wh.get('description'))), 400
    return jsonify(ok=True, bot=bot)

@app.route('/api/telegram/test', methods=['POST'])
@login_required
def api_telegram_test():
    u = current_user()
    if not u.telegram_chat_id: return jsonify(ok=False, error='Connect Telegram first.'), 400
    r = tg_api('sendMessage', {'chat_id': u.telegram_chat_id, 'text': '✅ Test from Staff Scheduler — Telegram works!'})
    return jsonify(ok=bool(r.get('ok')), error=r.get('description', ''))

@app.route('/manifest.json')
def pwa_manifest():
    from flask import Response
    manifest = {
        "id": "/dashboard",
        "name": "Staff Scheduler",
        "short_name": "Scheduler",
        "description": "Staff shift scheduling system",
        "start_url": "/dashboard",
        "scope": "/",
        "display": "standalone",
        "background_color": "#f0f4f8",
        "theme_color": "#1a9e9e",
        "orientation": "any",
        "icons": [
            {"src": "/static/icon-192.png", "sizes": "192x192", "type": "image/png", "purpose": "any"},
            {"src": "/static/icon-512.png", "sizes": "512x512", "type": "image/png", "purpose": "any"},
            {"src": "/static/icon-maskable-512.png", "sizes": "512x512", "type": "image/png", "purpose": "maskable"}
        ]
    }
    return Response(json.dumps(manifest), mimetype='application/manifest+json')

@app.route('/sw.js')
def service_worker():
    from flask import Response
    sw = """
const CACHE = 'sched-v2';
self.addEventListener('install', e => { e.waitUntil(caches.open(CACHE).then(c => c.addAll(
  ['/static/icon-192.png','/static/icon-512.png','/static/apple-touch-icon.png']))); self.skipWaiting(); });
self.addEventListener('activate', e => { e.waitUntil(caches.keys().then(ks => Promise.all(
  ks.filter(k => k !== CACHE).map(k => caches.delete(k))))); self.clients.claim(); });
self.addEventListener('fetch', e => {
  const r = e.request;
  if (r.method !== 'GET' || new URL(r.url).origin !== location.origin) return;
  e.respondWith(fetch(r).then(res => {
    if (res.ok && (r.url.includes('/static/') || r.url.includes('/api/my') || r.url.includes('/api/schedule/') || r.mode === 'navigate')) {
      const cp = res.clone(); caches.open(CACHE).then(c => c.put(r, cp));
    }
    return res;
  }).catch(() => caches.match(r)));
});
"""
    return Response(sw, mimetype='application/javascript', headers={'Service-Worker-Allowed': '/'})

_LOGIN_FAILS = {}   # ip -> [timestamps]

def _client_ip():
    return (request.headers.get('X-Forwarded-For', request.remote_addr or '') or '').split(',')[0].strip()

@app.route('/', methods=['GET', 'POST'])
@app.route('/login', methods=['GET', 'POST'])
def login():
    if request.method == 'POST':
        ip  = _client_ip()
        now = datetime.utcnow().timestamp()
        fails = [t for t in _LOGIN_FAILS.get(ip, []) if now - t < 900]
        _LOGIN_FAILS[ip] = fails
        if len(fails) >= 8:
            return render_template('login.html', error='Too many failed attempts. Try again in 15 minutes.')
        username = (request.form.get('username') or '').strip().lower()
        password = request.form.get('password') or ''
        if not username:
            return render_template('login.html', error='Please enter your username.')
        user = User.query.filter(db.func.lower(User.username) == username).first()
        first_setup = bool(user and user.role == 'admin' and not user.password_hash and password == '')
        if not first_setup and (not user or not user.check_password(password)):
            fails.append(now)
            return render_template('login.html', error='Incorrect username or password.')
        if first_setup:
            session.clear(); session['setup_uid'] = user.id
            return redirect(url_for('first_setup'))
        _LOGIN_FAILS.pop(ip, None)
        session.permanent = True
        session['user_id'] = user.id
        return redirect(url_for('dashboard'))
    if 'user_id' in session:
        u = current_user()
        if u:
            return redirect(url_for('dashboard'))
        session.clear()
    return render_template('login.html')

@app.route('/setup', methods=['GET', 'POST'])
def first_setup():
    """Admin has no password yet → must choose one before anything else."""
    uid = session.get('setup_uid')
    u = db.session.get(User, uid) if uid else None
    if not u or u.password_hash:
        session.pop('setup_uid', None)
        return redirect(url_for('login'))
    if request.method == 'POST':
        p1 = request.form.get('password') or ''; p2 = request.form.get('confirm') or ''
        if len(p1) < 6:
            return render_template('login.html', setup=True, error='Password must be at least 6 characters.')
        if p1 != p2:
            return render_template('login.html', setup=True, error='Passwords do not match.')
        u.set_password(p1); db.session.commit()
        session.clear(); session.permanent = True; session['user_id'] = u.id
        return redirect(url_for('dashboard'))
    return render_template('login.html', setup=True)

@app.route('/logout')
def logout():
    session.clear()
    return redirect(url_for('login'))

@app.route('/dashboard')
@login_required
def dashboard():
    u = current_user()
    if not u:
        return redirect(url_for('login'))
    return render_template('dashboard.html',
        user=u,
        shifts=SHIFTS,
        months=MONTHS,
        leave_types=LEAVE_TYPES,
        colors=COLORS,
        now=datetime.utcnow())

# ─────────────────────────────────────────────
# API — CURRENT USER
# ─────────────────────────────────────────────
@app.route('/api/me')
@login_required
def api_me():
    u = current_user()
    d = u.to_dict()
    d['unread_count'] = Notification.query.filter_by(user_id=u.id, is_read=False).count()
    return jsonify(d)

@app.route('/api/me/password', methods=['POST'])
@login_required
def api_change_password():
    u  = current_user()
    data = request.get_json()
    old  = data.get('old', '')
    new  = data.get('new', '')
    if u.password_hash and not u.check_password(old):
        return jsonify(ok=False, error='Current password incorrect'), 400
    if not new or len(new) < 6:
        return jsonify(ok=False, error='Password must be at least 6 characters'), 400
    u.set_password(new)
    db.session.commit()
    return jsonify(ok=True)

# ─────────────────────────────────────────────
# API — USERS (admin)
# ─────────────────────────────────────────────
@app.route('/api/users')
@login_required
def api_users():
    u = current_user()
    if u.role == 'admin':
        users = User.query.filter_by(is_active=True).order_by(User.role.desc(), User.sort_order, User.name).all()
    else:
        users = User.query.filter_by(is_active=True, role='employee').order_by(User.sort_order, User.name).all()
    return jsonify([x.to_dict() for x in users])

@app.route('/api/users', methods=['POST'])
@admin_required
def api_add_user():
    d = request.get_json()
    if not d.get('name') or not d.get('username'):
        return jsonify(ok=False, error='Name and username required'), 400
    if User.query.filter(db.func.lower(User.username) == d['username'].strip().lower()).first():
        return jsonify(ok=False, error='Username already exists'), 400
    idx = User.query.filter_by(role='employee').count()
    u   = User(
        name=d['name'].strip(), username=d['username'].strip().lower(),
        email=d.get('email','').strip(), role='employee',
        department=d.get('department',''), location=d.get('location',''),
        office=d.get('office',''), phone=d.get('phone',''),
        color=COLORS[idx % len(COLORS)],
        vac_days=int(d.get('vac_days', 21)), sick_days=int(d.get('sick_days', 14)),
        shift_pattern=idx % len(SHIFT_PATTERNS)
    )
    if len(d.get('password') or '') < 6:
        return jsonify(ok=False, error='Password must be at least 6 characters'), 400
    u.set_password(d.get('password', ''))
    db.session.add(u); db.session.commit()
    now = datetime.utcnow()
    ensure_schedule(u, now.year, now.month)
    return jsonify(ok=True, user=u.to_dict())

@app.route('/api/users/<int:uid>', methods=['PUT'])
@admin_required
def api_edit_user(uid):
    u = db.session.get(User, uid)
    if not u: return jsonify(ok=False, error='Not found'), 404
    d = request.get_json()
    for f in ('name','email','department','location','office','phone'):
        if f in d: setattr(u, f, d[f])
    if 'vac_days'   in d: u.vac_days   = int(d['vac_days'])
    if 'sick_days'  in d: u.sick_days  = int(d['sick_days'])
    if 'day_hours'  in d: u.day_hours  = float(d['day_hours'])
    if 'night_hours'in d: u.night_hours= float(d['night_hours'])
    if 'ntfy_topic' in d: u.ntfy_topic = d['ntfy_topic']
    if 'telegram_chat_id' in d: u.telegram_chat_id = d['telegram_chat_id']
    db.session.commit()
    return jsonify(ok=True, user=u.to_dict())

@app.route('/api/users/<int:uid>', methods=['DELETE'])
@admin_required
def api_delete_user(uid):
    u = db.session.get(User, uid)
    if not u or u.role == 'admin': return jsonify(ok=False, error='Cannot delete'), 400
    db.session.delete(u); db.session.commit()
    return jsonify(ok=True)

@app.route('/api/users/<int:uid>/password', methods=['POST'])
@admin_required
def api_set_password(uid):
    u  = db.session.get(User, uid)
    if not u: return jsonify(ok=False, error='Not found'), 404
    pw = (request.get_json() or {}).get('password', '')
    if len(pw) < 6: return jsonify(ok=False, error='Minimum 6 characters'), 400
    u.set_password(pw); db.session.commit()
    return jsonify(ok=True)

@app.route('/api/users/reorder', methods=['POST'])
@admin_required
def api_reorder_users():
    """Reorder employees: body = {"order": [id1, id2, id3, ...]}"""
    ids = (request.get_json() or {}).get('order', [])
    for idx, uid in enumerate(ids):
        u = User.query.get(uid)
        if u and u.role == 'employee':
            u.sort_order = idx
    db.session.commit()
    return jsonify(ok=True)

# ─────────────────────────────────────────────
# API — SCHEDULE
# ─────────────────────────────────────────────
@app.route('/api/schedule/<int:year>/<int:month>')
@login_required
def api_schedule(year, month):
    syncing = gsheet_auto_sync() == 'started'
    u = current_user()
    employees = User.query.filter_by(is_active=True, role='employee').order_by(User.sort_order, User.name).all()
    # ensure schedules exist for all employees
    for emp in employees:
        ensure_schedule(emp, year, month)
    days = calendar.monthrange(year, month)[1]
    today = date.today()
    result = []
    for emp in employees:
        row = dict(user=emp.to_dict(), shifts={}, hours={}, colors={})
        rows = Schedule.query.filter_by(user_id=emp.id, year=year, month=month).all()
        for s in rows:
            row['shifts'][str(s.day)] = s.shift_code
            if s.color or s.text_color:
                row['colors'][str(s.day)] = [s.color or '', s.text_color or '']
            if s.hours is not None:
                row['hours'][str(s.day)] = s.hours
        # empty days stay as '' (blank) — not auto-filled with DOF
        result.append(row)
    return jsonify(syncing=syncing, year=year, month=month, days=days,
                   first_weekday=date(year, month, 1).weekday(),
                   today=today.day if today.year==year and today.month==month else -1,
                   employees=result)

@app.route('/api/schedule', methods=['POST'])
@admin_required
def api_update_shift():
    d    = request.get_json()
    uid  = d.get('user_id')
    year = int(d.get('year'))
    month= int(d.get('month'))
    day  = int(d.get('day'))
    code  = d.get('shift_code','DOF')
    hrs   = d.get('hours')
    # Special: BLANK = delete the entry (show empty cell)
    emp_u = db.session.get(User, uid)
    if code == 'BLANK':
        s = Schedule.query.filter_by(user_id=uid, year=year, month=month, day=day).first()
        if s:
            log_change(emp_u, date(year, month, day), s.shift_code, '', 'edit')
            queue_sheet_write(emp_u, date(year, month, day), '')
            db.session.delete(s)
        db.session.commit()
        return jsonify(ok=True)
    if code not in SHIFTS: return jsonify(ok=False, error='Invalid shift'), 400
    s = Schedule.query.filter_by(user_id=uid, year=year, month=month, day=day).first()
    if emp_u:
        log_change(emp_u, date(year, month, day), s.shift_code if s else '', code, 'edit')
        if (s.shift_code if s else '') != code: queue_sheet_write(emp_u, date(year, month, day), code)
    if s:
        s.shift_code = code
        if hrs is not None: s.hours = float(hrs) if hrs != '' else None
    else:
        db.session.add(Schedule(user_id=uid, year=year, month=month, day=day, shift_code=code,
                                hours=float(hrs) if hrs not in (None,'') else None))
    db.session.commit()
    return jsonify(ok=True)

@app.route('/api/schedule/clear-month', methods=['POST'])
@admin_required
def api_clear_month():
    """Clear ALL schedule entries for a given month"""
    d     = request.get_json()
    year  = int(d.get('year'))
    month = int(d.get('month'))
    uid   = d.get('user_id')   # optional: if set, clear only that employee
    q = Schedule.query.filter_by(year=year, month=month)
    if uid: q = q.filter_by(user_id=uid)
    deleted = q.delete()
    log_bulk('clear', f'Cleared {MONTHS[month-1]} {year} ({deleted} cells)')
    db.session.commit()
    return jsonify(ok=True, deleted=deleted)

# ─────────────────────────────────────────────
# API — EMPLOYEE SELF-EDIT SCHEDULE
# ─────────────────────────────────────────────
@app.route('/api/my-schedule', methods=['POST'])
@login_required
def api_my_schedule_update():
    u = current_user()
    if u.role != 'admin':
        return jsonify(ok=False, error='Please send a request — changes need manager approval'), 403
    d    = request.get_json()
    year = int(d.get('year'))
    month= int(d.get('month'))
    day  = int(d.get('day'))
    code = d.get('shift_code', 'DOF')
    if code not in SHIFTS: return jsonify(ok=False, error='Invalid shift'), 400
    set_code(u, date(year, month, day), code, 'self')
    db.session.commit()
    return jsonify(ok=True)

# ─────────────────────────────────────────────
# API — EXCEL IMPORT
# ─────────────────────────────────────────────
EXCEL_MAP = {
    # Day
    'д': 'D', '12 д': 'D', '12д': 'D', '12 д.': 'D', 'd': 'D', '12d': 'D', '12 d': 'D',
    # Night
    'н': 'N', '12 н': 'N', '12н': 'N', '12 н.': 'N',
    # Day Senior — all Cyrillic/Latin/no-space combos
    '12д сс': 'DSS', '12 д сс': 'DSS', 'д сс': 'DSS',
    '12дсс': 'DSS', 'дсс': 'DSS',
    '12д cc': 'DSS', '12 д cc': 'DSS', 'д cc': 'DSS',
    '12дcc': 'DSS', 'дcc': 'DSS',
    '12д сc': 'DSS', '12д cс': 'DSS',
    '12д ss': 'DSS', '12 д ss': 'DSS', 'д ss': 'DSS',
    '12дss': 'DSS', 'дss': 'DSS',
    # Night Senior — all Cyrillic/Latin/no-space combos
    '12н сс': 'NSS', '12 н сс': 'NSS', 'н сс': 'NSS',
    '12нсс': 'NSS', 'нсс': 'NSS',
    '12н cc': 'NSS', '12 н cc': 'NSS', 'н cc': 'NSS',
    '12нcc': 'NSS', 'нcc': 'NSS',
    '12н сc': 'NSS', '12н cс': 'NSS',
    '12н ss': 'NSS', '12 н ss': 'NSS', 'н ss': 'NSS',
    '12нss': 'NSS', 'нss': 'NSS',
    # Day Trainee
    '12д/с': 'DS', '12 д/с': 'DS', 'д/с': 'DS', '12л/с': 'DS', '12 л/с': 'DS',
    '12д/c': 'DS', 'д/c': 'DS', '12д/s': 'DS',
    # Night Trainee
    '12н/с': 'NS', '12 н/с': 'NS', 'н/с': 'NS',
    '12н/c': 'NS', 'н/c': 'NS', '12н/s': 'NS',
    # Sick
    'б/л': 'BL', 'бл': 'BL', 'б/л.': 'BL',
    # Vacation paid
    'о/о': 'OO', 'оо': 'OO', 'о/о.': 'OO', 'o/o': 'OO',
    # Vacation unpaid / personal
    'о/с': 'OS', 'ос': 'OS', 'o/c': 'OS', 'o/с': 'OS', 'о/c': 'OS',
    # Day Off
    'д/оф': 'DOF', 'доф': 'DOF', 'д/оф.': 'DOF',
    'д/оф ': 'DOF', 'д/оф.': 'DOF',
}

@app.route('/api/schedule/import', methods=['POST'])
@admin_required
def api_import_excel():
    try:
        import openpyxl
    except ImportError:
        return jsonify(ok=False, error='openpyxl not installed'), 500
    f = request.files.get('file')
    if not f: return jsonify(ok=False, error='No file'), 400
    try:
        import calendar as _cal, re as _re
        from datetime import datetime as _dt, date as _date

        wb  = openpyxl.load_workbook(f, data_only=True)
        ws  = wb.active
        year        = int(request.form.get('year',  datetime.utcnow().year))
        month       = int(request.form.get('month', datetime.utcnow().month))
        clear_first = request.form.get('clear_first', '0') == '1'
        days_in_month = _cal.monthrange(year, month)[1]

        # ── Read all rows ──
        all_rows = list(ws.iter_rows())
        if len(all_rows) < 2:
            return jsonify(ok=False, error='File too short')

        SKIP_WORDS = {'mon','tue','wed','thu','fri','sat','sun',
                      'пн','вт','ср','чт','пт','сб','вс',
                      'monday','tuesday','wednesday','thursday','friday','saturday','sunday'}

        def clean_str(val):
            """Convert cell value to clean lowercase string."""
            if val is None: return ''
            s = str(val).strip().lower()
            # normalize unicode: replace NBSP and other whitespace
            s = s.replace('\xa0', ' ').replace('\u200b', '')
            s = _re.sub(r'\s+', ' ', s).strip()
            return s

        def norm(raw):
            if raw is None: return None
            v = clean_str(raw)
            if not v: return None
            # 1. direct lookup
            c = EXCEL_MAP.get(v)
            if c: return c
            # 2. replace ALL Latin look-alikes → Cyrillic
            v2 = (v.replace('o','о').replace('c','с').replace('a','а')
                   .replace('e','е').replace('x','х').replace('p','р')
                   .replace('h','н').replace('b','в').replace('m','м'))
            c = EXCEL_MAP.get(v2)
            if c: return c
            # 3. strip leading "12 " or "12" prefix and retry
            v3 = _re.sub(r'^\d+\s*', '', v2).strip()
            c = EXCEL_MAP.get(v3)
            if c: return c
            v4 = _re.sub(r'^\d+\s*', '', v).strip()
            c = EXCEL_MAP.get(v4)
            if c: return c
            # 4. Pattern-based matching (handles any encoding / spacing combo)
            vp = _re.sub(r'\d+', '', v2).strip()
            vp = _re.sub(r'\s+', ' ', vp).strip()
            is_senior  = bool(_re.search(r'[сc][сc]|ss', vp))
            is_trainee = bool(_re.search(r'[/\\][сcs]', vp))
            is_dof     = bool(_re.search(r'[оo][фf]', vp))
            is_day     = bool(_re.match(r'д', vp))
            is_night   = bool(_re.match(r'н', vp))
            if is_dof:   return 'DOF'
            if is_senior:
                if is_day:   return 'DSS'
                if is_night: return 'NSS'
            if is_trainee:
                if is_day:   return 'DS'
                if is_night: return 'NS'
            if _re.match(r'^д\s*$', vp): return 'D'
            if _re.match(r'^н\s*$', vp): return 'N'
            return None

        # ── Auto-detect col→day mapping from header rows ──
        # Find the row that has sequential day numbers (1,2,3...N)
        col_to_day = {}
        data_start_row = 2   # default: skip 2 header rows
        for ri, row in enumerate(all_rows[:5]):  # check first 5 rows
            day_cols = {}
            for ci, cell in enumerate(row):
                val = cell.value
                try:
                    if val is None: continue
                    if hasattr(val, 'day'):   # datetime object
                        d = val.day
                    else:
                        sv = str(val).strip()
                        # handle "4/1" → take last part after /
                        sv = sv.split('/')[-1].split('-')[-1].strip()
                        d = int(float(sv))
                    if 1 <= d <= 31:
                        day_cols[ci] = d
                except:
                    pass
            # If we found at least 20 day columns → this is the date header row
            if len(day_cols) >= 20:
                col_to_day = day_cols
                data_start_row = ri + 2  # employee rows start after date row + 1 more header
                break

        # Fallback: col B (index 1) = day 1
        if not col_to_day:
            col_to_day = {i: i for i in range(1, days_in_month + 1)}
            data_start_row = 2

        updated      = 0
        errors       = []
        unrecognized = {}   # {emp_name: {day: raw_val}}
        debug_rows   = []   # first 3 employees raw cells for debugging

        for row in all_rows[data_start_row:]:
            name_raw = row[0].value
            if not name_raw: continue
            name_str = str(name_raw).strip()
            if len(name_str) < 2 or name_str.lower() in SKIP_WORDS: continue
            # skip rows where first cell looks like a number/date
            try:
                float(name_str.replace('/', '').replace('-', ''))
                continue  # it's a number → skip
            except: pass

            # find employee by name
            clean = _re.sub(r'\s*[-–]\s*(ru|рu)\s*\d+.*', '', name_str, flags=_re.IGNORECASE).strip()
            emp = User.query.filter(User.name.ilike(f'%{clean}%'), User.role=='employee').first()
            if not emp:
                for word in [w for w in clean.split() if len(w) > 2]:
                    emp = User.query.filter(User.name.ilike(f'%{word}%'), User.role=='employee').first()
                    if emp: break
            if not emp:
                errors.append(f'Not found: {name_str}')
                continue

            # clear old data first if requested
            if clear_first:
                Schedule.query.filter_by(user_id=emp.id, year=year, month=month).delete()
                db.session.flush()

            # read shifts using col_to_day mapping
            raw_cells = {}
            for col_idx, day_num in col_to_day.items():
                if col_idx >= len(row): continue
                if day_num < 1 or day_num > days_in_month: continue
                cell_val = row[col_idx].value
                raw_cells[str(day_num)] = str(cell_val) if cell_val is not None else ''
                code = norm(cell_val)
                if not code:
                    if cell_val not in (None, '') and str(cell_val).strip():
                        unrecognized.setdefault(emp.name, {})[str(day_num)] = str(cell_val).strip()
                    continue
                s = Schedule.query.filter_by(user_id=emp.id, year=year, month=month, day=day_num).first()
                if s:   s.shift_code = code
                else:   db.session.add(Schedule(user_id=emp.id, year=year, month=month, day=day_num, shift_code=code))
                updated += 1

            if len(debug_rows) < 5:
                debug_rows.append({'name': emp.name, 'cells': raw_cells})

        log_bulk('import', f'Excel import: {MONTHS[month-1]} {year} — {updated} cells')
        db.session.commit()
        # Build warning from unrecognized
        warn_parts = []
        for ename, days in list(unrecognized.items())[:3]:
            warn_parts.append(f'{ename}: ' + ', '.join(f'Day{d}="{v}"' for d,v in list(days.items())[:5]))
        warn = ' | '.join(warn_parts) if warn_parts else ''
        return jsonify(ok=True, updated=updated, errors=errors, warning=warn,
                       debug=debug_rows, col_map_size=len(col_to_day),
                       data_start=data_start_row)
    except Exception as e:
        import traceback
        return jsonify(ok=False, error=str(e), trace=traceback.format_exc())

# ─────────────────────────────────────────────
# GSHEET → SCHEDULE IMPORT
# ─────────────────────────────────────────────
# Rows / cells containing these labels are silently skipped during import.
GSHEET_IGNORE_PATTERNS = [
    r'^melbet',
    r'^linebet',
    r'^ru\s*\d+',
    r'^\s*1\s*x\s*bet',
    r'^\s*1x-?bet',
    r'by\s*\d+\s*$',
]

def _gsheet_is_ignored(text):
    if not text:
        return False
    import re as __re
    s = str(text).strip().lower()
    if not s:
        return False
    for pat in GSHEET_IGNORE_PATTERNS:
        if __re.search(pat, s):
            return True
    return False

def _norm_color(c, default):
    c = (c or '').strip().lower()
    return '' if not c or c == default else c

def gsheet_links():
    try: return json.loads(AppSettings.get('gsheet_links', '') or '{}')
    except Exception: return {}

def month_sheet_url(y, m):
    """The Google Sheet link for a month: its own file if one was added, else the main link."""
    return gsheet_links().get(f'{y}-{m:02d}') or AppSettings.get('gsheet_url', '')

def _fetch_sheet_grid(sid, gid):
    """(values, backgrounds, font_colours). Colours come from the Apps Script web app when it is connected;
    otherwise only values (CSV export) and the colour grids are None."""
    url = AppSettings.get('gsheet_write_url', '')
    if url:
        try:
            import urllib.request as _ur, urllib.parse as _up
            q = _up.urlencode({'secret': AppSettings.get('gsheet_write_secret', ''), 'gid': gid or '', 'sid': sid or ''})
            r = _ur.urlopen(url + ('&' if '?' in url else '?') + q, timeout=25)
            d = json.loads(r.read().decode('utf-8') or '{}')
            if d.get('ok') and isinstance(d.get('values'), list):
                AppSettings.put('gsheet_script_v', str(d.get('v', 1)))
                return d['values'], d.get('bg'), d.get('fg')
            print(f"[SHEET READ] apps script said: {d.get('error')}")
        except Exception as e:
            print(f'[SHEET READ] falling back to CSV: {e}')
    import csv, io
    return list(csv.reader(io.StringIO(_fetch_gsheet_csv(sid, gid)))), None, None

def _grid_at(grid, r, c):
    try: return grid[r][c]
    except (IndexError, TypeError): return ''

MONTH_WORDS = {
    1: ('january', 'янв', 'يناير', 'كانون الثاني'), 2: ('february', 'фев', 'فبراير', 'شباط'),
    3: ('march', 'март', 'мар', 'مارس', 'آذار'), 4: ('april', 'апр', 'أبريل', 'نيسان'),
    5: ('may', 'мая', 'май', 'مايو', 'أيار'), 6: ('june', 'июн', 'يونيو', 'حزيران'),
    7: ('july', 'июл', 'يوليو', 'تموز'), 8: ('august', 'авг', 'أغسطس', 'آب'),
    9: ('september', 'сен', 'سبتمبر', 'أيلول'), 10: ('october', 'окт', 'أكتوبر', 'تشرين الأول'),
    11: ('november', 'ноя', 'نوفمبر', 'تشرين الثاني'), 12: ('december', 'дек', 'ديسمبر', 'كانون الأول'),
}

def _detect_sheet_month(rows, header_ri):
    """Which month is this tab for? Looks at 'M/D' day headers (11/1, 11/2 …), then month names in the top rows."""
    import re as _r
    from collections import Counter
    if header_ri is not None and header_ri < len(rows):
        c = Counter()
        for cell in rows[header_ri]:
            m = _r.match(r'^\s*(\d{1,2})\s*/\s*(\d{1,2})', str(cell or ''))
            if m and 1 <= int(m.group(1)) <= 12:
                c[int(m.group(1))] += 1
        if c and c.most_common(1)[0][1] >= 10:
            return c.most_common(1)[0][0]
    top = ' '.join(str(x or '') for r in rows[:3] for x in r[:6]).lower()
    for mn, words in MONTH_WORDS.items():
        if any(w in top for w in words):
            return mn
    return None

def _match_employee(name, login=''):
    """Sheet row → employee. Order: login (column B) = username, exact name, words in any order,
    name contains, then a single unique word match. Never guesses between two people."""
    emps = User.query.filter_by(role='employee').all()
    norm = lambda x: ' '.join(str(x or '').lower().replace('\xa0', ' ').split())
    n, lg = norm(name), norm(login)
    if lg:
        for e in emps:
            if norm(e.username) == lg: return e
    for e in emps:
        if norm(e.name) == n: return e
    ws = set(n.split())
    for e in emps:
        if ws and set(norm(e.name).split()) == ws: return e
    hits = [e for e in emps if n and (n in norm(e.name) or (len(norm(e.name)) > 3 and norm(e.name) in n))]
    if len(hits) == 1: return hits[0]
    for w in sorted([w for w in ws if len(w) > 3], key=len, reverse=True):
        hits = [e for e in emps if w in norm(e.name).split()]
        if len(hits) == 1: return hits[0]
    return None

def _gsheet_import(year, month, clear_first=True, source='import'):
    """Import one month from the configured Google Sheet. Returns (dict, http_status).
    The tab's own month (from its headers) must match — a November tab is never written into December."""
    import csv, io, calendar as _cal, re as _re2
    try:
        raw = month_sheet_url(year, month)
        sid, gid = _extract_gsheet_ids(raw)
        if not sid:
            return dict(ok=False, error='Google Sheet URL not configured. Go to Settings and paste the link first.'), 400

        days_in_month = _cal.monthrange(year, month)[1]

        try:
            all_rows, bg_rows, fg_rows = _fetch_sheet_grid(sid, gid)
        except RuntimeError as e:
            return dict(ok=False, error=str(e)), 502

        if len(all_rows) < 2:
            return dict(ok=False, error='Sheet is empty or too short'), 400

        SKIP_WORDS = {'mon','tue','wed','thu','fri','sat','sun',
                      'пн','вт','ср','чт','пт','сб','вс',
                      'monday','tuesday','wednesday','thursday','friday','saturday','sunday',
                      'employee','name','имя','сотрудник',
                      'day','night','sum','total','тотал','итого','день','ночь'}

        def clean_str(val):
            if val is None:
                return ''
            s = str(val).strip().lower()
            s = s.replace('\xa0', ' ').replace('\u200b', '')
            s = _re2.sub(r'\s+', ' ', s).strip()
            return s

        def norm(raw):
            """Convert a raw cell into a schedule code or None."""
            if raw is None:
                return None
            v = clean_str(raw)
            if not v:
                return None
            # Silently ignore brand labels appearing as shift cells
            if _gsheet_is_ignored(v):
                return None
            c = EXCEL_MAP.get(v)
            if c:
                return c
            v2 = (v.replace('o','о').replace('c','с').replace('a','а')
                   .replace('e','е').replace('x','х').replace('p','р')
                   .replace('h','н').replace('b','в').replace('m','м'))
            c = EXCEL_MAP.get(v2)
            if c:
                return c
            v3 = _re2.sub(r'^\d+\s*', '', v2).strip()
            c = EXCEL_MAP.get(v3)
            if c:
                return c
            v4 = _re2.sub(r'^\d+\s*', '', v).strip()
            c = EXCEL_MAP.get(v4)
            if c:
                return c
            vp = _re2.sub(r'\d+', '', v2).strip()
            vp = _re2.sub(r'\s+', ' ', vp).strip()
            is_senior  = bool(_re2.search(r'[сc][сc]|ss', vp))
            is_trainee = bool(_re2.search(r'[/\\][сcs]', vp))
            is_dof     = bool(_re2.search(r'[оo][фf]', vp))
            is_day     = bool(_re2.match(r'д', vp))
            is_night   = bool(_re2.match(r'н', vp))
            if is_dof:
                return 'DOF'
            if is_senior:
                if is_day:   return 'DSS'
                if is_night: return 'NSS'
            if is_trainee:
                if is_day:   return 'DS'
                if is_night: return 'NS'
            if _re2.match(r'^д\s*$', vp): return 'D'
            if _re2.match(r'^н\s*$', vp): return 'N'
            return None

        # ── Auto-detect day-header row (a row containing 1..31 sequential ints) ──
        col_to_day = {}
        data_start_row = 2
        header_ri = None
        for ri, row in enumerate(all_rows[:8]):
            day_cols = {}
            for ci, cell in enumerate(row):
                if cell is None:
                    continue
                sv = str(cell).strip()
                if not sv:
                    continue
                sv = sv.split('/')[-1].split('-')[-1].strip()
                try:
                    d = int(float(sv))
                    if 1 <= d <= 31:
                        day_cols[ci] = d
                except Exception:
                    pass
            if len(day_cols) >= 20:
                col_to_day = day_cols
                data_start_row = ri + 1
                header_ri = ri
                break

        sheet_month = _detect_sheet_month(all_rows, header_ri)
        if sheet_month and sheet_month != month:
            return dict(ok=False, wrong_month=True, sheet_month=sheet_month,
                        error=f'The Google Sheet tab is for {MONTHS[sheet_month-1]}, not {MONTHS[month-1]} {year}. '
                              f'Nothing was changed. Put the link of the {MONTHS[month-1]} tab in Settings.'), 409

        if not col_to_day:
            # Fallback — if we cannot detect a date row, assume col B..AF map to days 1..31
            col_to_day = {i: i for i in range(1, min(32, days_in_month + 1))}

        updated       = 0
        before        = {}
        skipped_label = []
        not_found     = []
        matched_emps  = []

        for _ri, row in enumerate(all_rows[data_start_row:], start=data_start_row):
            if not row:
                continue
            name_raw = row[0] if len(row) > 0 else ''
            if not name_raw:
                continue
            name_str = str(name_raw).strip()
            if not name_str:
                continue
            low = name_str.lower()
            if len(name_str) < 2 or low in SKIP_WORDS or low.startswith('фио') or 'full name' in low:
                continue
            # skip rows that are pure numbers/dates
            try:
                float(name_str.replace('/', '').replace('-', ''))
                continue
            except Exception:
                pass
            # skip brand / category rows (Melbet 8, linebet, Ru 100, 8 by 4, ...)
            if _gsheet_is_ignored(name_str):
                skipped_label.append(name_str)
                continue

            # clean name: drop trailing " - Ru 100", "-linebet", etc.
            clean = name_str
            clean = _re2.sub(r'[-–]\s*(ru|рu)\s*\d+.*', '', clean, flags=_re2.IGNORECASE).strip()
            clean = _re2.sub(r'[-–]\s*(linebet|melbet|1xbet).*', '', clean, flags=_re2.IGNORECASE).strip()
            clean = _re2.sub(r'\s*[-–]\s*$', '', clean).strip()   # trailing dash

            emp = _match_employee(clean, row[1] if len(row) > 1 else '')
            if not emp:
                not_found.append(name_str)
                continue
            # remember how this person is written in the sheet, so write-back finds the same row
            if AppSettings.get(f'sheetname_{emp.id}', '') != name_str:
                AppSettings.put(f'sheetname_{emp.id}', name_str)

            if emp.id not in before:
                before[emp.id] = (emp, {x.day: x.shift_code for x in Schedule.query.filter_by(user_id=emp.id, year=year, month=month).all()})
            if clear_first:
                Schedule.query.filter_by(user_id=emp.id, year=year, month=month).delete()
                db.session.flush()

            matched_emps.append(emp.name)

            for col_idx, day_num in col_to_day.items():
                if col_idx >= len(row):
                    continue
                if day_num < 1 or day_num > days_in_month:
                    continue
                cell_val = row[col_idx]
                code = norm(cell_val)
                if not code:
                    continue
                bgc = _norm_color(_grid_at(bg_rows, _ri, col_idx), '#ffffff') or None
                fgc = _norm_color(_grid_at(fg_rows, _ri, col_idx), '#000000') or None
                s = Schedule.query.filter_by(user_id=emp.id, year=year, month=month, day=day_num).first()
                if s:
                    s.shift_code = code
                    if bg_rows is not None: s.color, s.text_color = bgc, fgc
                else:
                    db.session.add(Schedule(user_id=emp.id, year=year, month=month, day=day_num, shift_code=code,
                                            color=bgc, text_color=fgc))
                updated += 1

        protect_pending(year, month)
        db.session.flush()
        changed = 0
        for uid, (emp, old) in before.items():
            new = {x.day: x.shift_code for x in Schedule.query.filter_by(user_id=uid, year=year, month=month).all()}
            for dd in sorted(set(old) | set(new)):
                if old.get(dd, '') != new.get(dd, ''):
                    changed += 1
                    db.session.add(ChangeLog(actor_name='Google Sheet', user_id=uid, user_name=emp.name,
                                             date=date(year, month, dd), old_code=old.get(dd, ''),
                                             new_code=new.get(dd, ''), source='sheet'))
        if source == 'import':
            log_bulk('import', f'Google Sheet import: {MONTHS[month-1]} {year} — {updated} cells, {changed} changed')
        db.session.commit()

        # Deduplicate and limit
        matched_emps = sorted(set(matched_emps))
        not_found    = sorted(set(not_found))
        skipped_label = sorted(set(skipped_label))

        return dict(
            ok         = True,
            changed    = changed,
            updated    = updated,
            matched    = matched_emps,
            not_found  = not_found,
            skipped    = skipped_label,
            col_map_size = len(col_to_day),
            data_start = data_start_row,
            year       = year,
            month      = month,
        ), 200
    except Exception as e:
        import traceback
        db.session.rollback()
        return dict(ok=False, error=str(e), trace=traceback.format_exc()[:800]), 500

@app.route('/api/schedule/import-from-gsheet', methods=['POST'])
@admin_required
def api_import_from_gsheet():
    payload = request.get_json(silent=True) or {}
    year  = int(payload.get('year')  or request.form.get('year')  or datetime.utcnow().year)
    month = int(payload.get('month') or request.form.get('month') or datetime.utcnow().month)
    clear_first = str(payload.get('clear_first', request.form.get('clear_first', '1'))) == '1'
    res, code = _gsheet_import(year, month, clear_first)
    AppSettings.put('gsheet_last_sync', datetime.utcnow().isoformat())
    return jsonify(res), code

# ── Auto-sync: Google Sheet is the source of truth; pulled at most every 5 minutes ──
_GS_LOCK = threading.Lock()

def _local_today():
    return (datetime.utcnow() + timedelta(hours=4)).date()   # Yerevan time

def gsheet_auto_sync(force=False):
    """Pull from the Google Sheet if auto-sync is on and the last pull is older than 5 min.
    Page loads never wait for it: the pull runs in the background (Sync now still waits)."""
    if not force:
        try:
            if AppSettings.get('gsheet_auto', 'true') != 'true' or not AppSettings.get('gsheet_url', ''):
                return None
            last = AppSettings.get('gsheet_last_sync', '')
            if last and datetime.utcnow() - datetime.fromisoformat(last) < timedelta(minutes=5):
                return None
        except Exception:
            return None
        def _bg():
            with app.app_context():
                _gsheet_auto_sync_run(False)
        threading.Thread(target=_bg, daemon=True).start()
        return 'started'
    return _gsheet_auto_sync_run(True)

def _gsheet_auto_sync_run(force=False):
    try:
        if _pending_get() and AppSettings.get('gsheet_write_url', ''):
            try: write_and_track([])
            except Exception as e: db.session.rollback(); print(f'[SHEET RETRY] {e}')
        if AppSettings.get('gsheet_auto', 'true') != 'true' or not AppSettings.get('gsheet_url', ''):
            return None
        last = AppSettings.get('gsheet_last_sync', '')
        if not force and last:
            try:
                if datetime.utcnow() - datetime.fromisoformat(last) < timedelta(minutes=5):
                    return None
            except ValueError:
                pass
        if not _GS_LOCK.acquire(blocking=False):
            return None
        try:
            AppSettings.put('gsheet_last_sync', datetime.utcnow().isoformat())
            t = _local_today()
            cur = f'{t.year}-{t.month:02d}'
            links = gsheet_links()
            results = []
            res, code = _gsheet_import(t.year, t.month, True, source='sheet')
            if res.get('wrong_month') and cur not in links:   # main tab already holds another month → sync that one
                sm = res['sheet_month']; sy = t.year + (1 if sm < t.month - 6 else 0) - (1 if sm > t.month + 6 else 0)
                res, code = _gsheet_import(sy, sm, True, source='sheet')
                t = date(sy, sm, 1)
            if res.get('ok') and cur not in links:
                AppSettings.put('gsheet_month', f'{t.year}-{t.month:02d}')
            results.append((f'{t.year}-{t.month:02d}', res))
            nxt = _local_today().replace(day=28) + timedelta(days=5)
            for key in sorted(links):                          # also next month if it has its own file
                if key > cur and key <= f'{nxt.year}-{nxt.month:02d}' and key != results[0][0]:
                    y_, m_ = int(key[:4]), int(key[5:])
                    r2, _ = _gsheet_import(y_, m_, True, source='sheet')
                    results.append((key, r2))
            pack = lambda k, r: dict(month=k, ok=r.get('ok'), error=r.get('error', ''), changed=r.get('changed', 0),
                                     matched=len(r.get('matched', [])), not_found=r.get('not_found', [])[:20])
            first = pack(*results[0])
            AppSettings.put('gsheet_last_result', json.dumps(dict(first, at=datetime.utcnow().isoformat() + 'Z',
                            months=[pack(k, r) for k, r in results]), ensure_ascii=False))
            return res
        finally:
            _GS_LOCK.release()
    except Exception as e:
        db.session.rollback()
        print(f'[GSHEET AUTO] {e}')
        return None

@app.route('/api/gsheet/sync-status')
@admin_required
def api_gsheet_sync_status():
    try: last = json.loads(AppSettings.get('gsheet_last_result', '') or '{}')
    except Exception: last = {}
    return jsonify(auto=AppSettings.get('gsheet_auto', 'true') == 'true', last=last)

@app.route('/api/gsheet/links', methods=['GET', 'POST'])
@admin_required
def api_gsheet_links():
    links = gsheet_links()
    if request.method == 'POST':
        d = request.get_json() or {}
        key = (d.get('month') or '').strip()      # YYYY-MM
        url = (d.get('url') or '').strip()
        import re as _r
        if not _r.match(r'^\d{4}-\d{2}$', key): return jsonify(ok=False, error='Choose a month'), 400
        if url:
            if not _extract_gsheet_ids(url)[0]: return jsonify(ok=False, error='That is not a Google Sheet link'), 400
            links[key] = url
        else:
            links.pop(key, None)
        AppSettings.put('gsheet_links', json.dumps(links))
    main_sid = _extract_gsheet_ids(AppSettings.get('gsheet_url', ''))[0]
    other_file = any(_extract_gsheet_ids(u)[0] != main_sid for u in links.values())
    return jsonify(ok=True, links=links, script_v=AppSettings.get('gsheet_script_v', '1'),
                   needs_update=other_file and AppSettings.get('gsheet_script_v', '1') < '2')

@app.route('/api/gsheet/sync-now', methods=['POST'])
@admin_required
def api_gsheet_sync_now():
    res = gsheet_auto_sync(force=True)
    return jsonify(res or dict(ok=False, error='Auto-sync is off or no Google Sheet link is set.'))

# ─────────────────────────────────────────────
# API — REQUESTS
# ─────────────────────────────────────────────
@app.route('/api/requests')
@login_required
def api_requests():
    u      = current_user()
    status = request.args.get('status', 'all')
    rtype  = request.args.get('type', 'all')
    q = Request.query
    if u.role != 'admin':
        q = q.filter(db.or_(Request.user_id == u.id, Request.target_user_id == u.id))
    if status != 'all':
        q = q.filter_by(status=status)
    if rtype != 'all':
        q = q.filter_by(type=rtype)
    reqs = q.order_by(Request.created_at.desc()).all()
    return jsonify([r.to_dict() for r in reqs])

@app.route('/api/requests/leave', methods=['POST'])
@login_required
def api_submit_leave():
    u    = current_user()
    d    = request.get_json()
    lt   = d.get('leave_type','annual')
    sd   = date.fromisoformat(d['start_date'])
    ed   = date.fromisoformat(d['end_date'])
    days = (ed - sd).days + 1
    if days < 1: return jsonify(ok=False, error='Invalid dates'), 400
    req  = Request(type='leave', user_id=u.id, leave_type=lt,
                   start_date=sd, end_date=ed, days_count=days,
                   reason=d.get('reason',''))
    db.session.add(req); db.session.commit()
    notify_admin_new_request(u, req)
    return jsonify(ok=True, request=req.to_dict())

@app.route('/api/requests/swap', methods=['POST'])
@login_required
def api_submit_swap():
    u    = current_user()
    d    = request.get_json()
    tid  = d.get('target_user_id')
    tu   = db.session.get(User, tid) if tid else None
    if not tu: return jsonify(ok=False, error='Target employee not found'), 400
    sd   = date.fromisoformat(d['swap_date'])
    year, month, day = sd.year, sd.month, sd.day
    ensure_schedule(u, year, month); ensure_schedule(tu, year, month)
    us   = Schedule.query.filter_by(user_id=u.id,  year=year, month=month, day=day).first()
    ts   = Schedule.query.filter_by(user_id=tu.id, year=year, month=month, day=day).first()
    if tu.id == u.id: return jsonify(ok=False, error='Choose a colleague'), 400
    dup = Request.query.filter(Request.type == 'swap', Request.user_id == u.id, Request.swap_date == sd,
                               Request.status.in_(['awaiting_peer', 'pending'])).first()
    if dup: return jsonify(ok=False, error='You already have an open swap request for this date'), 400
    req  = Request(type='swap', user_id=u.id, target_user_id=tid,
                   swap_date=sd,
                   user_shift=us.shift_code if us else 'DOF',
                   target_shift=ts.shift_code if ts else 'DOF',
                   reason=d.get('reason',''), status='awaiting_peer')
    db.session.add(req); db.session.commit()
    is_cover = (req.target_shift or 'DOF') == 'DOF' and (req.user_shift or 'DOF') != 'DOF'
    notify_user(tu, '🛟 Cover request — please answer' if is_cover else '🔄 Swap request — please answer',
                (f'{u.name} asks you to cover their {SHIFTS.get(req.user_shift, {}).get("name", req.user_shift)} shift on {sd} '
                 f'(you are off that day; {u.name} gets the day off).' if is_cover else
                 f'{u.name} wants to swap shifts with you on {sd}: you take {req.user_shift}, '
                 f'{u.name} takes {req.target_shift}.') + ' Accept or decline below, or in Staff Scheduler → Swap Request.',
                buttons=[('✅ Accept', f'peer:{req.id}:1'), ('❌ Decline', f'peer:{req.id}:0')])
    return jsonify(ok=True, request=req.to_dict())

def apply_peer(req, u, accept, note=''):
    """The colleague accepts/declines a swap. Only after both agree does it go to the admin."""
    if not req or req.type != 'swap' or req.target_user_id != u.id or req.status != 'awaiting_peer':
        return 'Request not found or already answered'
    emp = db.session.get(User, req.user_id)
    if accept:
        req.status = 'pending'; req.updated_at = datetime.utcnow()
        db.session.commit()
        notify_user(emp, '🤝 Swap accepted by colleague', f'{u.name} agreed to swap on {req.swap_date}. Waiting for manager approval.', 'info', email=False)
        notify_admin_new_request(emp, req)
        admin = User.query.filter_by(role='admin').first()
        if admin:
            db.session.add(Notification(user_id=admin.id, type='info',
                message=f'🤝 Both agreed: {emp.name} ⇄ {u.name} on {req.swap_date} — ready for your approval'))
            db.session.commit()
    else:
        req.status = 'declined'; req.admin_note = (note or '')[:300]; req.updated_at = datetime.utcnow()
        db.session.commit()
        notify_user(emp, '🚫 Swap declined', f'{u.name} declined the swap on {req.swap_date}.' + (f' Note: {req.admin_note}' if req.admin_note else ''), 'rejected', email=False)
    return None

@app.route('/api/requests/<int:rid>/peer', methods=['POST'])
@login_required
def api_peer_answer(rid):
    d = request.get_json() or {}
    err = apply_peer(db.session.get(Request, rid), current_user(), bool(d.get('accept')), d.get('note') or '')
    return (jsonify(ok=False, error=err), 400) if err else jsonify(ok=True)

@app.route('/api/requests/draft', methods=['POST'])
@login_required
def api_submit_draft():
    u    = current_user()
    d    = request.get_json()
    dd   = date.fromisoformat(d['draft_date'])
    code = d.get('proposed_shift','DOF')
    if code not in SHIFTS: return jsonify(ok=False, error='Invalid shift'), 400
    ensure_schedule(u, dd.year, dd.month)
    cur  = Schedule.query.filter_by(user_id=u.id, year=dd.year, month=dd.month, day=dd.day).first()
    # check no pending draft for same date
    dup  = Request.query.filter_by(type='draft', user_id=u.id, draft_date=dd, status='pending').first()
    if dup: return jsonify(ok=False, error='A pending proposal already exists for this date'), 400
    req  = Request(type='draft', user_id=u.id, draft_date=dd,
                   proposed_shift=code, current_shift_code=cur.shift_code if cur else 'DOF',
                   reason=d.get('reason',''))
    db.session.add(req); db.session.commit()
    notify_admin_new_request(u, req)
    return jsonify(ok=True, request=req.to_dict())

def apply_approval(req, note=''):
    """Approve a pending request and apply it to the schedule (and the Google Sheet). Returns error or None."""
    if not req or req.status != 'pending':
        return 'Request not found or already processed'
    req.status     = 'approved'
    req.admin_note = note
    req.updated_at = datetime.utcnow()
    emp  = db.session.get(User, req.user_id)
    if req.type == 'leave':
        d = req.start_date
        while d <= req.end_date:
            code = 'BL' if req.leave_type == 'sick' else ('OS' if req.leave_type == 'personal' else 'OO')
            set_code(emp, d, code, 'leave', f'Leave request #{req.id}')
            d += timedelta(days=1)
    elif req.type == 'swap':
        tu   = db.session.get(User, req.target_user_id)
        sd   = req.swap_date
        set_code(emp, sd, req.target_shift or 'DOF', 'swap', f'Swap #{req.id} with {tu.name}')
        set_code(tu,  sd, req.user_shift or 'DOF',   'swap', f'Swap #{req.id} with {emp.name}')
        notify_user(tu, '✅ Swap approved', f'Your shift swap on {req.swap_date} with {emp.name} was approved.', 'approved')
    elif req.type == 'draft':
        set_code(emp, req.draft_date, req.proposed_shift, 'draft', f'Proposal #{req.id}')
    db.session.commit()
    notify_and_email(emp, req, note)
    return None

def apply_rejection(req, note=''):
    if not req or req.status != 'pending':
        return 'Request not found or already processed'
    req.status     = 'rejected'
    req.admin_note = note
    req.updated_at = datetime.utcnow()
    db.session.commit()
    notify_and_email(db.session.get(User, req.user_id), req, note)
    return None

@app.route('/api/requests/<int:rid>/approve', methods=['POST'])
@admin_required
def api_approve(rid):
    err = apply_approval(db.session.get(Request, rid), (request.get_json() or {}).get('note', ''))
    return (jsonify(ok=False, error=err), 400) if err else jsonify(ok=True)

@app.route('/api/requests/<int:rid>/reject', methods=['POST'])
@admin_required
def api_reject(rid):
    err = apply_rejection(db.session.get(Request, rid), (request.get_json() or {}).get('note', ''))
    return (jsonify(ok=False, error=err), 400) if err else jsonify(ok=True)

# ─────────────────────────────────────────────
# API — NOTIFICATIONS
# ─────────────────────────────────────────────
@app.route('/api/notifications')
@login_required
def api_notifications():
    u     = current_user()
    notifs= Notification.query.filter_by(user_id=u.id).order_by(Notification.created_at.desc()).limit(50).all()
    unread= Notification.query.filter_by(user_id=u.id, is_read=False).count()
    return jsonify(notifications=[n.to_dict() for n in notifs], unread=unread)

@app.route('/api/notifications/read', methods=['POST'])
@login_required
def api_mark_read():
    u = current_user()
    Notification.query.filter_by(user_id=u.id, is_read=False).update({'is_read': True})
    db.session.commit()
    return jsonify(ok=True)

# ─────────────────────────────────────────────
# API — SETTINGS (email + shifts)
# ─────────────────────────────────────────────
@app.route('/api/settings', methods=['GET'])
@admin_required
def api_get_settings():
    return jsonify(
        smtp_server  = AppSettings.get('smtp_server', 'smtp.gmail.com'),
        smtp_port    = AppSettings.get('smtp_port',   '587'),
        smtp_user    = AppSettings.get('smtp_user',   ''),
        smtp_pass    = '••••••••' if (AppSettings.get('smtp_pass', '') or os.environ.get('SMTP_PASS')) else '',
        from_name    = AppSettings.get('from_name',   'Staff Scheduler'),
        email_enabled= AppSettings.get('email_enabled','false'),
        day_hours    = AppSettings.get('day_hours',   '12'),
        night_hours  = AppSettings.get('night_hours', '12'),
        schedule_locked = AppSettings.get('schedule_locked', 'false'),
        ntfy_topic   = AppSettings.get('ntfy_topic',  ''),
        gsheet_url   = AppSettings.get('gsheet_url',  ''),
        gsheet_auto  = AppSettings.get('gsheet_auto', 'true'),
        app_version  = (os.environ.get('RENDER_GIT_COMMIT', '') or 'local')[:7],
    )

@app.route('/api/settings', methods=['POST'])
@admin_required
def api_save_settings():
    d = request.get_json()
    for key in ('smtp_server','smtp_port','smtp_user','smtp_pass','from_name',
                'email_enabled','day_hours','night_hours','schedule_locked','ntfy_topic',
                'gsheet_url','gsheet_auto'):
        if key in d:
            if key == 'smtp_pass' and (d[key] or '').startswith('••'):
                continue
            AppSettings.put(key, d[key])
    return jsonify(ok=True)

# ─────────────────────────────────────────────
# GOOGLE SHEET LIVE READ
# ─────────────────────────────────────────────
# Words/brands to hide or replace in the sheet before showing to users.
GSHEET_BRAND_REPLACEMENTS = [
    (r'\bMELBET\s*1\b', 'TEAM B'),
    (r'\bMELBET\s*2\b', 'TEAM C'),
    (r'\bMELBET\s*3\b', 'TEAM D'),
    (r'\bMELBET\b',      'TEAM B'),
    (r'\b1\s*X\s*BET\b','TEAM A'),
    (r'\b1XBET\b',        'TEAM A'),
]

def _extract_gsheet_ids(url):
    import re
    if not url:
        return None, None
    m = re.search(r'/spreadsheets/d/([a-zA-Z0-9_-]+)', url)
    if not m:
        return None, None
    sid = m.group(1)
    gid_m = re.search(r'[?&#]gid=(\d+)', url)
    gid = gid_m.group(1) if gid_m else '0'
    return sid, gid

def _sanitize_cell(text):
    import re
    if not text:
        return text
    s = str(text)
    for pattern, repl in GSHEET_BRAND_REPLACEMENTS:
        s = re.sub(pattern, repl, s, flags=re.IGNORECASE)
    return s

def _fetch_gsheet_csv(sheet_id, gid):
    import urllib.request as _ur
    import urllib.error as _ue
    url = f'https://docs.google.com/spreadsheets/d/{sheet_id}/export?format=csv&gid={gid}'
    req = _ur.Request(url, headers={'User-Agent': 'Mozilla/5.0 StaffScheduler'})
    try:
        with _ur.urlopen(req, timeout=15) as resp:
            data = resp.read()
        try:
            return data.decode('utf-8')
        except UnicodeDecodeError:
            return data.decode('cp1252', errors='replace')
    except _ue.HTTPError as e:
        raise RuntimeError(f'Google returned {e.code}. Make sure the sheet is shared as "Anyone with the link can view".')
    except Exception as e:
        raise RuntimeError(f'Could not load sheet: {e}')

@app.route('/api/gsheet')
@login_required
def api_gsheet_info():
    raw = AppSettings.get('gsheet_url', '')
    sid, gid = _extract_gsheet_ids(raw)
    return jsonify(
        raw_url    = raw,
        configured = bool(sid),
        sheet_id   = sid or '',
        gid        = gid or '',
    )

@app.route('/api/gsheet/export')
@login_required
def api_gsheet_export():
    """Fetch the live Google Sheet, sanitize brand names, and return as .xlsx."""
    import csv, io
    try:
        import openpyxl
        from openpyxl.utils import get_column_letter
        from openpyxl.styles import Font, PatternFill, Alignment, Border, Side
    except ImportError:
        return jsonify(ok=False, error='openpyxl not installed'), 500

    raw = AppSettings.get('gsheet_url', '')
    sid, gid = _extract_gsheet_ids(raw)
    if not sid:
        return jsonify(ok=False, error='Google Sheet URL not configured'), 400

    try:
        csv_text = _fetch_gsheet_csv(sid, gid)
    except RuntimeError as e:
        return jsonify(ok=False, error=str(e)), 502

    rows = list(csv.reader(io.StringIO(csv_text)))

    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = 'Schedule'

    header_font   = Font(bold=True, color='FFFFFF', size=11)
    header_fill   = PatternFill('solid', fgColor='4F46E5')
    center        = Alignment(horizontal='center', vertical='center', wrap_text=True)
    thin          = Side(border_style='thin', color='CBD5E0')
    border        = Border(top=thin, left=thin, right=thin, bottom=thin)
    alt_fill      = PatternFill('solid', fgColor='F7FAFC')

    for r_idx, row in enumerate(rows, start=1):
        for c_idx, cell in enumerate(row, start=1):
            v = _sanitize_cell(cell) if cell else ''
            wc = ws.cell(row=r_idx, column=c_idx, value=v)
            wc.alignment = center
            wc.border    = border
            if r_idx == 1:
                wc.font = header_font
                wc.fill = header_fill
            elif r_idx % 2 == 0:
                wc.fill = alt_fill

    # auto-width columns (basic)
    max_cols = ws.max_column
    for col_idx in range(1, max_cols + 1):
        max_len = 0
        for row_idx in range(1, ws.max_row + 1):
            val = ws.cell(row=row_idx, column=col_idx).value
            if val:
                ln = len(str(val))
                if ln > max_len:
                    max_len = ln
        width = min(max(max_len + 2, 8), 28)
        ws.column_dimensions[get_column_letter(col_idx)].width = width

    ws.row_dimensions[1].height = 26
    ws.freeze_panes = 'A2'

    bio = io.BytesIO()
    wb.save(bio)
    bio.seek(0)

    from datetime import datetime as _dt
    fname = 'schedule_' + _dt.utcnow().strftime('%Y%m%d_%H%M') + '.xlsx'
    return send_file(
        bio,
        as_attachment=True,
        download_name=fname,
        mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
    )

@app.route('/api/gsheet/data')
@login_required
def api_gsheet_data():
    import csv, io
    raw = AppSettings.get('gsheet_url', '')
    sid, gid = _extract_gsheet_ids(raw)
    if not sid:
        return jsonify(ok=False, error='No Google Sheet URL configured. Ask the admin to add one in Settings.'), 400
    try:
        grid, bgg, fgg = _fetch_sheet_grid(sid, gid)
    except RuntimeError as e:
        return jsonify(ok=False, error=str(e)), 502

    rows, bgs, fgs = [], [], []
    for ri, row in enumerate(grid):
        cleaned = [_sanitize_cell(c) for c in row]
        if any((c or '').strip() for c in cleaned):
            rows.append(cleaned)
            bgs.append([_norm_color(_grid_at(bgg, ri, ci), '#ffffff') for ci in range(len(row))] if bgg is not None else None)
            fgs.append([_norm_color(_grid_at(fgg, ri, ci), '#000000') for ci in range(len(row))] if fgg is not None else None)

    max_non_empty = 0
    for r in rows:
        last = 0
        for i, c in enumerate(r):
            if (c or '').strip():
                last = i + 1
        if last > max_non_empty:
            max_non_empty = last
    rows = [r[:max_non_empty] for r in rows]
    has_colors = any(b is not None for b in bgs)
    return jsonify(ok=True, rows=rows, count=len(rows),
                   bg=[(b or [])[:max_non_empty] for b in bgs] if has_colors else None,
                   fg=[(f or [])[:max_non_empty] for f in fgs] if has_colors else None)

@app.route('/api/settings/test-push', methods=['POST'])
@admin_required
def api_test_push():
    topic = AppSettings.get('ntfy_topic', '') or os.environ.get('NTFY_TOPIC', '')
    if not topic:
        return jsonify(ok=False, error='No ntfy topic set')
    try:
        import urllib.request as _ur
        url = f'https://ntfy.sh/{topic}'
        req = _ur.Request(url, data=b'Staff Scheduler: Test notification!',
                          method='POST',
                          headers={
                              'Title': 'Test Notification',
                              'Priority': '3',
                              'Tags': 'bell'
                          })
        resp = _ur.urlopen(req, timeout=10)
        resp_body = resp.read().decode('utf-8')
        return jsonify(ok=True, message=f'Sent to ntfy.sh/{topic}', response=resp_body)
    except Exception as e:
        return jsonify(ok=False, error=f'ntfy error: {str(e)}')

@app.route('/api/requests/apply-approved', methods=['POST'])
@admin_required
def api_apply_approved_drafts():
    """Apply all approved draft requests to the actual schedule"""
    drafts = Request.query.filter_by(type='draft', status='approved').all()
    applied = 0
    for req in drafts:
        dd = req.draft_date
        if get_code(req.user_id, dd) != req.proposed_shift:
            set_code(db.session.get(User, req.user_id), dd, req.proposed_shift, 'draft', f'Proposal #{req.id}')
            applied += 1
    db.session.commit()
    return jsonify(ok=True, applied=applied)

@app.route('/api/settings/test-email', methods=['POST'])
@admin_required
def api_test_email():
    u = current_user()
    if not u.email:
        return jsonify(ok=False, error='Admin has no email set'), 400
    try:
        smtp_srv  = AppSettings.get('smtp_server', 'smtp.gmail.com')
        smtp_port = int(AppSettings.get('smtp_port', '587'))
        smtp_user = AppSettings.get('smtp_user', '')
        smtp_pass = os.environ.get('SMTP_PASS') or AppSettings.get('smtp_pass', '')
        from_name = AppSettings.get('from_name', 'Staff Scheduler')
        enabled   = AppSettings.get('email_enabled', 'false') == 'true'
        if not enabled:
            return jsonify(ok=False, error='Email is disabled — enable it first')
        if AppSettings.get('gsheet_write_url', ''):
            r = send_via_script(u.email, 'Test — Staff Scheduler', '<p>✅ Email is working (sent through your Google account).</p>')
            if r and r.get('ok'):
                return jsonify(ok=True, message=f'Email sent to {u.email} through Google')
            return jsonify(ok=False, error='Google script: ' + str((r or {}).get('error', 'no answer')) +
                           ' — open Apps Script, Deploy → Manage deployments → ✏️ → New version → Deploy, and allow e-mail access.')
        if os.environ.get('RENDER'):
            return jsonify(ok=False, error="Render's free plan blocks e-mail (SMTP). Connect the Google Apps Script in Settings → ✍️ Write changes back to Google Sheet — e-mails will then go out from your Gmail.")
        if not smtp_user:
            return jsonify(ok=False, error='No sender email set')
        if not smtp_pass:
            return jsonify(ok=False, error='No App Password set')
        msg = MIMEMultipart('alternative')
        msg['Subject'] = 'Test — Staff Scheduler'
        msg['From']    = f'{from_name} <{smtp_user}>'
        msg['To']      = u.email
        msg.attach(MIMEText('<p>✅ Email configuration is working!</p>', 'html', 'utf-8'))
        with smtplib.SMTP(smtp_srv, smtp_port) as srv:
            srv.ehlo(); srv.starttls(); srv.ehlo()
            srv.login(smtp_user, smtp_pass)
            srv.sendmail(smtp_user, u.email, msg.as_string())
        return jsonify(ok=True, message=f'Email sent to {u.email}')
    except Exception as e:
        return jsonify(ok=False, error=str(e))

# ─────────────────────────────────────────────
# API — STATS
# ─────────────────────────────────────────────
@app.route('/api/stats')
@admin_required
def api_stats():
    total    = User.query.filter_by(role='employee', is_active=True).count()
    pending  = Request.query.filter_by(status='pending').count()
    approved = Request.query.filter_by(status='approved').count()
    rejected = Request.query.filter_by(status='rejected').count()
    recent   = Request.query.filter_by(status='pending').order_by(Request.created_at.desc()).limit(5).all()
    return jsonify(total=total, pending=pending, approved=approved, rejected=rejected,
                   recent=[r.to_dict() for r in recent])

# ─────────────────────────────────────────────
# COVERAGE · RULES · CHANGE LOG · ABSENCE · EXPORT   (v2)
# ─────────────────────────────────────────────
class ChangeLog(db.Model):
    id         = db.Column(db.Integer, primary_key=True)
    ts         = db.Column(db.DateTime, default=datetime.utcnow, index=True)
    actor_id   = db.Column(db.Integer)
    actor_name = db.Column(db.String(100), default='')
    user_id    = db.Column(db.Integer, index=True)
    user_name  = db.Column(db.String(100), default='')
    date       = db.Column(db.Date)
    old_code   = db.Column(db.String(10), default='')
    new_code   = db.Column(db.String(10), default='')
    source     = db.Column(db.String(20), default='edit')   # edit|self|swap|draft|leave|absence|cover|copy|import
    note       = db.Column(db.Text, default='')

    def to_dict(self):
        return dict(id=self.id, ts=self.ts.strftime('%Y-%m-%d %H:%M') if self.ts else '',
                    actor=self.actor_name or '', user_id=self.user_id, user=self.user_name or '',
                    date=str(self.date) if self.date else '', old=self.old_code or '',
                    new=self.new_code or '', source=self.source or '', note=self.note or '')

DAY_CODES   = ('D', 'DSS', 'DS')
NIGHT_CODES = ('N', 'NSS', 'NS')
TRAINEE_CODES = ('DS', 'NS')
LEAVE_CODES = ('BL', 'OO', 'OS')
CYR_CODES = {'D': '12 д', 'N': '12 н', 'DSS': '12 д сс', 'NSS': '12 н сс', 'DS': '12 д/с',
             'NS': '12 н/с', 'BL': 'б/л', 'OO': 'о/о', 'OS': 'о/с', 'DOF': 'д/оф'}

def cov_settings():
    def num(k, d):
        try: return int(float(AppSettings.get(k, str(d)) or d))
        except Exception: return d
    return dict(
        excluded   = AppSettings.get('cov_excluded', ''),
        min_day    = num('cov_min_day', 3),
        min_night  = num('cov_min_night', 3),
        max_consec = num('cov_max_consec', 4),
        max_hours  = num('cov_max_hours', 0),
        count_trainees = AppSettings.get('cov_count_trainees', 'true') == 'true',
        cycle_len  = num('cov_cycle_len', 4),
    )

def is_excluded(u, cfg=None):
    cfg = cfg or cov_settings()
    words = [w.strip().lower() for w in (cfg['excluded'] or '').split(',') if w.strip()]
    hay = ' '.join([(u.location or ''), (u.office or ''), (u.department or '')]).lower()
    return any(w in hay for w in words)

def office_of(u):
    return (u.office or u.location or 'Other').strip() or 'Other'

def log_change(user, d, old, new, source, note='', actor=None):
    if (old or '') == (new or ''):
        return
    a = actor or current_user() or getattr(g, 'actor', None)
    db.session.add(ChangeLog(actor_id=a.id if a else None, actor_name=(a.name + (' (Telegram)' if getattr(g, 'via_tg', False) else '')) if a else 'system',
                             user_id=user.id, user_name=user.name, date=d,
                             old_code=old or '', new_code=new or '', source=source, note=note))

def log_bulk(source, note):
    a = current_user()
    db.session.add(ChangeLog(actor_id=a.id if a else None, actor_name=a.name if a else 'system',
                             user_id=None, user_name='— whole team —', source=source, note=note))

def get_code(uid, d):
    s = Schedule.query.filter_by(user_id=uid, year=d.year, month=d.month, day=d.day).first()
    return s.shift_code if s else ''

def queue_sheet_write(user, d, code):
    """Remember a change so it is also written into the Google Sheet after this request."""
    try:
        if not AppSettings.get('gsheet_write_url', ''): return
        key = f'{d.year}-{d.month:02d}'
        links = gsheet_links()
        if key in links:
            url = links[key]
            same_file = _extract_gsheet_ids(url)[0] == _extract_gsheet_ids(AppSettings.get('gsheet_url', ''))[0]
            if not same_file and AppSettings.get('gsheet_script_v', '1') < '2': return   # old script can't open other files
        else:
            gm = AppSettings.get('gsheet_month', '')
            t = _local_today()
            if key != (gm or f'{t.year}-{t.month:02d}'): return        # the main tab holds one month only
            url = AppSettings.get('gsheet_url', '')
        sid, gid = _extract_gsheet_ids(url)
        if not sid: return
        lst = getattr(g, '_sheet_writes', None)
        if lst is None: lst = g._sheet_writes = []
        lst.append(dict(name=AppSettings.get(f'sheetname_{user.id}', '') or user.name, login=user.username or '',
                        day=d.day, value=CYR_CODES.get(code, code) if code else '', sid=sid, gid=gid or '',
                        uid=user.id, date=d.isoformat(), code=code or '', at=datetime.utcnow().isoformat()))
    except RuntimeError:
        pass

def flush_sheet_writes(items):
    url = AppSettings.get('gsheet_write_url', '')
    if not url or not items: return None
    import urllib.request as _ur
    groups = {}
    main_sid, main_gid = _extract_gsheet_ids(AppSettings.get('gsheet_url', ''))
    for it in items:
        groups.setdefault((it.get('sid', main_sid), it.get('gid', main_gid)), []).append(it)
    total = dict(ok=True, updated=0, missing=[])
    for (sid, gid), chs in groups.items():
        body = json.dumps(dict(secret=AppSettings.get('gsheet_write_secret', ''), sid=sid or '', gid=gid or '',
                               changes=chs)).encode('utf-8')
        try:
            r = _ur.urlopen(_ur.Request(url, data=body, headers={'Content-Type': 'application/json'}, method='POST'), timeout=25)
            res = json.loads(r.read().decode('utf-8') or '{}')
        except Exception as e:
            res = dict(ok=False, error=str(e))
        if res.get('test'): return res
        total['updated'] += res.get('updated', 0); total['missing'] += res.get('missing', [])
        if not res.get('ok'): total.update(ok=False, error=res.get('error', ''))
    print(f'[SHEET WRITE] {total}')
    return total

# ── Reliable write-back: anything not confirmed by the sheet stays in a queue, is retried,
#    and is protected from being overwritten by the next pull from the sheet. ──
_SW_LOCK = threading.Lock()

def _pending_get():
    try: return json.loads(AppSettings.get('sheet_pending', '') or '[]')
    except Exception: return []

def _pending_put(lst):
    AppSettings.put('sheet_pending', json.dumps(lst[-300:], ensure_ascii=False))

def _cell_key(it):
    return (it.get('sid'), it.get('gid'), it.get('uid') or it.get('name'), it.get('day'))

def write_and_track(items):
    """Write items to the sheet; keep failed ones in the pending queue; alert once per new failure."""
    with _SW_LOCK:
        pending = {_cell_key(i): i for i in _pending_get()}
        for it in items: pending[_cell_key(it)] = dict(it, tries=pending.get(_cell_key(it), {}).get('tries', 0))
        todo = list(pending.values())
        res = flush_sheet_writes([{k: v for k, v in it.items() if k != 'tries'} for it in todo])
        if res is None: return None
        missing = set(res.get('missing') or [])
        failed_all = not res.get('ok')
        still, new_fail = [], []
        for it in todo:
            miss = f"{it.get('name')} / day {it.get('day')}" in missing
            if failed_all or miss:
                it['tries'] = it.get('tries', 0) + 1
                if it['tries'] <= 50: still.append(it)
                if it['tries'] == 1: new_fail.append(it)
        _pending_put(still)
        AppSettings.put('gsheet_write_last', json.dumps(dict(res, at=datetime.utcnow().isoformat() + 'Z',
                        n=len(todo), pending=len(still)), ensure_ascii=False))
        if new_fail:
            msg = ('⚠️ Google Sheet not updated yet for: ' +
                   ', '.join(f"{i.get('name')} {i.get('date')} → {i.get('value') or 'empty'}" for i in new_fail[:8]) +
                   ('. Reason: ' + str(res.get('error')) if res.get('error') else
                    '. Name not found in the sheet — check the name in column A.') +
                   ' The app keeps your change and retries automatically every few minutes.')
            adm = User.query.filter_by(role='admin').first()
            if adm:
                db.session.add(Notification(user_id=adm.id, type='rejected', message=msg)); db.session.commit()
            send_telegram_notification('⚠️ Google Sheet', msg)
        return res

def protect_pending(year, month):
    """After a pull from the sheet: an app change the sheet hasn't received yet is put back — but only
    for 30 minutes. If the sheet already shows it, or the change is older, the sheet wins."""
    keep, changed = [], False
    for it in _pending_get():
        try:
            d = date.fromisoformat(it.get('date', ''))
        except ValueError:
            changed = True; continue
        if (d.year, d.month) != (year, month) or not it.get('uid'):
            keep.append(it); continue
        sc = Schedule.query.filter_by(user_id=it['uid'], year=d.year, month=d.month, day=d.day).first()
        code = it.get('code') or ''
        sheet_code = sc.shift_code if sc else ''
        try: age = datetime.utcnow() - datetime.fromisoformat(it.get('at', ''))
        except Exception: age = timedelta(days=1)
        if sheet_code == code or age > timedelta(minutes=30):
            changed = True; continue                     # the sheet has it, or it is too old → let the sheet decide
        keep.append(it)
        if not code:
            if sc: db.session.delete(sc)
        elif sc:
            sc.shift_code = code
        else:
            db.session.add(Schedule(user_id=it['uid'], year=d.year, month=d.month, day=d.day, shift_code=code))
    if changed:
        _pending_put(keep)

@app.after_request
def _after_sheet_writes(resp):
    items = getattr(g, '_sheet_writes', None)
    if items and resp.status_code < 400:
        AppSettings.put('gsheet_last_sync', datetime.utcnow().isoformat())   # give the sheet time before re-reading
        def _bg(items=list(items)):
            with app.app_context():
                try:
                    write_and_track(items)
                except Exception as e:
                    db.session.rollback(); print(f'[SHEET WRITE BG] {e}')
        threading.Thread(target=_bg, daemon=True).start()
    return resp

@app.route('/api/gsheet/pending')
@admin_required
def api_gsheet_pending():
    return jsonify(pending=[{k: i.get(k) for k in ('name', 'date', 'value', 'tries')} for i in _pending_get()])

def _write_secret():
    s_ = AppSettings.get('gsheet_write_secret', '')
    if not s_:
        import secrets
        s_ = secrets.token_urlsafe(16); AppSettings.put('gsheet_write_secret', s_)
    return s_

@app.route('/api/gsheet/write-config', methods=['GET', 'POST'])
@admin_required
def api_gsheet_write_config():
    if request.method == 'POST':
        AppSettings.put('gsheet_write_url', ((request.get_json() or {}).get('url') or '').strip())
    try: last = json.loads(AppSettings.get('gsheet_write_last', '') or '{}')
    except Exception: last = {}
    return jsonify(url=AppSettings.get('gsheet_write_url', ''), secret=_write_secret(), last=last)

@app.route('/api/gsheet/write-test', methods=['POST'])
@admin_required
def api_gsheet_write_test():
    res = flush_sheet_writes([dict(test=True)])
    if res and res.get('ok'): AppSettings.put('gsheet_script_v', str(res.get('v', 1)))
    return jsonify(res or dict(ok=False, error='Paste the Apps Script web-app URL first.'))


APPS_SCRIPT_TEMPLATE = r"""// Staff Scheduler ⇄ Google Sheet (reads values + colours, writes approved changes, sends the e-mails).
// Paste in: Extensions → Apps Script. After changing it: Deploy → Manage deployments → ✏️ → Version: New → Deploy.
var SECRET = '__SECRET__';

var VERSION = 3;

// sid = spreadsheet id (so one script works for every month's file), gid = tab id
function pickSheet(gid, sid) {
  var ss = sid ? SpreadsheetApp.openById(sid) : SpreadsheetApp.getActiveSpreadsheet(), sh = null;
  if (gid !== '' && gid != null) {
    ss.getSheets().forEach(function (s) { if (String(s.getSheetId()) === String(gid)) sh = s; });
    if (!sh) throw new Error('tab not found in ' + ss.getName());
  }
  return sh || ss.getSheets()[0];
}

// read: values + cell colours (so colours from the sheet show in the app)
function doGet(e) {
  var p = (e && e.parameter) || {};
  if (p.secret !== SECRET) return out({ok: false, error: 'wrong secret'});
  var sh = pickSheet(p.gid, p.sid), rg = sh.getDataRange();
  return out({ok: true, v: VERSION, sheet: sh.getName(), values: rg.getDisplayValues(),
              bg: rg.getBackgrounds(), fg: rg.getFontColors()});
}

// write: changes approved in the app
function doPost(e) {
  var body = JSON.parse((e.postData && e.postData.contents) || '{}');
  if (body.secret !== SECRET) return out({ok: false, error: 'wrong secret'});
  if (body.action === 'mail') {          // e-mails go out from your Gmail (Render's free plan blocks SMTP)
    MailApp.sendEmail({to: body.to, subject: body.subject, htmlBody: body.html, name: body.name || 'Staff Scheduler'});
    return out({ok: true, sent: body.to, left_today: MailApp.getRemainingDailyQuota()});
  }
  var sh = pickSheet(body.gid, body.sid);
  var data = sh.getDataRange().getValues();
  // find the row with the day numbers 1..31
  var dayCol = {}, start = 0;
  for (var r = 0; r < Math.min(8, data.length); r++) {
    var m = {}, n = 0;
    for (var c = 0; c < data[r].length; c++) {
      var v = data[r][c], d = null;
      if (v instanceof Date) d = v.getDate();
      else {
        var t = String(v).trim().split('/').pop().split('-').pop().trim();
        if (/^\d{1,2}(\.0+)?$/.test(t)) d = parseInt(t, 10);
      }
      if (d && d >= 1 && d <= 31 && !(d in m)) { m[d] = c; n++; }
    }
    if (n >= 20) { dayCol = m; start = r + 1; break; }
  }
  var changes = body.changes || [];
  if (changes.length === 1 && changes[0].test)
    return out({ok: true, v: VERSION, test: true, sheet: sh.getName(), days: Object.keys(dayCol).length});
  function clean(x) {
    return String(x || '').toLowerCase()
      .replace(/[-–]\s*(ru|рu)\s*\d+.*/i, '').replace(/[-–]\s*(linebet|melbet|1xbet).*/i, '')
      .replace(/\s*[-–]\s*$/, '').replace(/\s+/g, ' ').trim();
  }
  var done = 0, missing = [];
  changes.forEach(function (ch) {
    var want = clean(ch.name), row = -1, r;
    var login = String(ch.login || '').toLowerCase().trim();
    var words = function (x) { return clean(x).split(' ').sort().join(' '); };
    for (r = start; r < data.length; r++) { if (clean(data[r][0]) === want) { row = r; break; } }
    if (row < 0 && login) for (r = start; r < data.length; r++) {
      if (String(data[r][1] || '').toLowerCase().trim() === login) { row = r; break; } }
    if (row < 0) for (r = start; r < data.length; r++) { if (words(data[r][0]) === words(ch.name)) { row = r; break; } }
    if (row < 0) for (r = start; r < data.length; r++) {
      var nm = clean(data[r][0]);
      if (nm.length > 2 && (nm.indexOf(want) >= 0 || want.indexOf(nm) >= 0)) { row = r; break; }
    }
    var col = dayCol[ch.day];
    if (row < 0 || col == null) { missing.push(ch.name + ' / day ' + ch.day); return; }
    sh.getRange(row + 1, col + 1).setValue(ch.value);
    done++;
  });
  return out({ok: true, updated: done, missing: missing});
}

function out(o) {
  return ContentService.createTextOutput(JSON.stringify(o)).setMimeType(ContentService.MimeType.JSON);
}
"""

@app.route('/api/gsheet/apps-script')
@admin_required
def api_apps_script():
    from flask import Response
    return Response(APPS_SCRIPT_TEMPLATE.replace('__SECRET__', _write_secret()), mimetype='text/plain; charset=utf-8')

def set_code(user, d, code, source, note=''):
    """Set (or clear with '') a cell and log it. Caller commits."""
    s = Schedule.query.filter_by(user_id=user.id, year=d.year, month=d.month, day=d.day).first()
    old = s.shift_code if s else ''
    if not code:
        if s: db.session.delete(s)
    elif s:
        s.shift_code = code
    else:
        db.session.add(Schedule(user_id=user.id, year=d.year, month=d.month, day=d.day, shift_code=code))
    log_change(user, d, old, code, source, note)
    if old != code and source != 'copy':
        queue_sheet_write(user, d, code)
    return old

def _codes_map(users, start, end, overrides=None):
    """{uid: {date: code}} for range, with optional overrides {(uid,date): code}."""
    ids = [u.id for u in users]
    m = {uid: {} for uid in ids}
    if ids:
        q = Schedule.query.filter(Schedule.user_id.in_(ids))
        months = set()
        d = start
        while d <= end:
            months.add((d.year, d.month)); d += timedelta(days=1)
        conds = [db.and_(Schedule.year == y, Schedule.month == mo) for y, mo in months]
        for s in q.filter(db.or_(*conds)).all():
            try: dd = date(s.year, s.month, s.day)
            except ValueError: continue
            if start <= dd <= end: m[s.user_id][dd] = s.shift_code
    for (uid, dd), c in (overrides or {}).items():
        if uid in m: m[uid][dd] = c
    return m

def _kind(code):
    if code in DAY_CODES: return 'D'
    if code in NIGHT_CODES: return 'N'
    return ''

def rule_violations(user, codes, start, end, cfg):
    """codes: {date: code} covering at least start-7 .. end+1. Returns list of dicts."""
    out = []
    d = start
    while d <= end:
        k  = _kind(codes.get(d, ''))
        kp = _kind(codes.get(d - timedelta(days=1), ''))
        if k == 'D' and kp == 'N':
            out.append(dict(user_id=user.id, user=user.name, date=str(d), rule='no_rest',
                            msg=f'{user.name}: Night on {d - timedelta(days=1)} then Day on {d} — 0h rest'))
        if k:
            run = 1; x = d - timedelta(days=1)
            while _kind(codes.get(x, '')) and run <= 31:
                run += 1; x -= timedelta(days=1)
            nxt = _kind(codes.get(d + timedelta(days=1), ''))
            if run > cfg['max_consec'] and not nxt:
                out.append(dict(user_id=user.id, user=user.name, date=str(d), rule='consecutive',
                                msg=f'{user.name}: {run} working days in a row ending {d} (max {cfg["max_consec"]})'))
        d += timedelta(days=1)
    if cfg['max_hours']:
        hrs = 0
        d = start
        while d <= end:
            k = _kind(codes.get(d, ''))
            if k == 'D': hrs += user.day_hours or 12
            elif k == 'N': hrs += user.night_hours or 12
            d += timedelta(days=1)
        if hrs > cfg['max_hours']:
            out.append(dict(user_id=user.id, user=user.name, date=str(end), rule='hours',
                            msg=f'{user.name}: {hrs:g}h this month (max {cfg["max_hours"]}h)'))
    return out

def team_users(include_excluded=False, cfg=None):
    cfg = cfg or cov_settings()
    us = User.query.filter_by(is_active=True, role='employee').order_by(User.sort_order, User.name).all()
    return us if include_excluded else [u for u in us if not is_excluded(u, cfg)]

def compute_coverage(year, month, office=None, overrides=None):
    cfg   = cov_settings()
    users = team_users(cfg=cfg)
    if office:
        users = [u for u in users if office_of(u) == office]
    ndays = calendar.monthrange(year, month)[1]
    start, end = date(year, month, 1), date(year, month, ndays)
    cmap = _codes_map(users, start - timedelta(days=8), end + timedelta(days=1), overrides)
    days, hours = [], []
    def counted(code):
        return code and (cfg['count_trainees'] or code not in TRAINEE_CODES)
    for i in range(1, ndays + 1):
        d = date(year, month, i); prev = d - timedelta(days=1)
        rec = dict(day=i, date=str(d), D=0, N=0, D_tr=0, N_tr=0, D_names=[], N_names=[], by_office={})
        for u in users:
            c = cmap[u.id].get(d, '')
            k = _kind(c)
            if not k: continue
            off = rec['by_office'].setdefault(office_of(u), {'D': 0, 'N': 0})
            if c in TRAINEE_CODES: rec[k + '_tr'] += 1
            if counted(c):
                rec[k] += 1; off[k] += 1
            rec[k + '_names'].append(u.name + (' (trainee)' if c in TRAINEE_CODES else ''))
        rec['D_short'] = max(0, cfg['min_day'] - rec['D'])
        rec['N_short'] = max(0, cfg['min_night'] - rec['N'])
        days.append(rec)
        row = []
        for h in range(24):
            n = 0
            for u in users:
                c  = cmap[u.id].get(d, ''); cp = cmap[u.id].get(prev, '')
                if (9 <= h < 21 and counted(c) and _kind(c) == 'D') or \
                   (h >= 21 and counted(c) and _kind(c) == 'N') or \
                   (h < 9 and counted(cp) and _kind(cp) == 'N'):
                    n += 1
            row.append(n)
        hours.append(row)
    viol = []
    for u in users:
        viol += rule_violations(u, cmap[u.id], start, end, cfg)
    offices = sorted({office_of(u) for u in team_users(cfg=cfg)})
    excluded = [u.name for u in team_users(True, cfg) if is_excluded(u, cfg)]
    warnings = []
    for r in days:
        if r['D_short']: warnings.append(dict(date=r['date'], shift='D', msg=f"{r['date']}: Day shift short by {r['D_short']} ({r['D']}/{cfg['min_day']})"))
        if r['N_short']: warnings.append(dict(date=r['date'], shift='N', msg=f"{r['date']}: Night shift short by {r['N_short']} ({r['N']}/{cfg['min_night']})"))
    return dict(year=year, month=month, days=days, hours=hours, violations=viol, warnings=warnings,
                offices=offices, office=office or '', excluded=excluded, settings=cfg,
                headcount=len(users))

@app.route('/api/coverage/<int:year>/<int:month>')
@admin_required
def api_coverage(year, month):
    syncing = gsheet_auto_sync() == 'started'
    return jsonify(dict(compute_coverage(year, month, request.args.get('office') or None), syncing=syncing))

@app.route('/api/coverage/settings', methods=['POST'])
@admin_required
def api_coverage_settings():
    d = request.get_json() or {}
    for k in ('cov_excluded', 'cov_min_day', 'cov_min_night', 'cov_max_consec',
              'cov_max_hours', 'cov_count_trainees', 'cov_cycle_len'):
        if k in d: AppSettings.put(k, d[k])
    return jsonify(ok=True, settings=cov_settings())

def check_changes(changes):
    """changes: [(user, date, code)] → {violations:[new only], coverage:[...]}"""
    cfg = cov_settings()
    if not changes: return dict(violations=[], coverage=[])
    dates = [c[1] for c in changes]
    start, end = min(dates) - timedelta(days=8), max(dates) + timedelta(days=8)
    users = {c[0].id: c[0] for c in changes}
    before = _codes_map(list(users.values()), start, end)
    ov = {(c[0].id, c[1]): c[2] for c in changes}
    after = _codes_map(list(users.values()), start, end, ov)
    viol = []
    for uid, u in users.items():
        lo, hi = min(dates) - timedelta(days=1), max(dates) + timedelta(days=cfg['max_consec'] + 1)
        b = {(v['rule'], v['date']) for v in rule_violations(u, before[uid], lo, hi, cfg)}
        for v in rule_violations(u, after[uid], lo, hi, cfg):
            if (v['rule'], v['date']) not in b and v['rule'] != 'hours':
                viol.append(v)
    cov = []
    excluded_ids = {u.id for u in users.values() if is_excluded(u, cfg)}
    for d in sorted(set(dates)):
        team = team_users(cfg=cfg)
        cm_b = _codes_map(team, d, d); cm_a = _codes_map(team, d, d, ov)
        def cnt(cm, k):
            return sum(1 for u in team if _kind(cm[u.id].get(d, '')) == k and
                       (cfg['count_trainees'] or cm[u.id].get(d, '') not in TRAINEE_CODES))
        for k, mn in (('D', cfg['min_day']), ('N', cfg['min_night'])):
            b, a = cnt(cm_b, k), cnt(cm_a, k)
            if b != a or a < mn:
                cov.append(dict(date=str(d), shift=k, before=b, after=a, min=mn, short=a < mn))
    return dict(violations=viol, coverage=cov)

@app.route('/api/requests/<int:rid>/check')
@admin_required
def api_request_check(rid):
    r = db.session.get(Request, rid)
    if not r: return jsonify(violations=[], coverage=[])
    emp = db.session.get(User, r.user_id)
    ch = []
    if r.type == 'swap' and r.target_user_id:
        tu = db.session.get(User, r.target_user_id)
        ch = [(emp, r.swap_date, r.target_shift or ''), (tu, r.swap_date, r.user_shift or '')]
    elif r.type == 'draft':
        ch = [(emp, r.draft_date, r.proposed_shift)]
    elif r.type == 'leave':
        code = 'BL' if r.leave_type == 'sick' else ('OS' if r.leave_type == 'personal' else 'OO')
        d = r.start_date
        while d <= r.end_date and len(ch) < 62:
            ch.append((emp, d, code)); d += timedelta(days=1)
    return jsonify(check_changes(ch))

@app.route('/api/schedule/check', methods=['POST'])
@admin_required
def api_schedule_check():
    items = (request.get_json() or {}).get('changes', [])
    ch = []
    for it in items:
        u = db.session.get(User, int(it['user_id']))
        if u: ch.append((u, date(int(it['year']), int(it['month']), int(it['day'])), it.get('shift_code') or ''))
    return jsonify(check_changes(ch))

def replacement_candidates(d, kind, exclude_uid=None):
    cfg = cov_settings()
    team = team_users(cfg=cfg)
    cmap = _codes_map(team, d - timedelta(days=cfg['max_consec'] + 2), d + timedelta(days=cfg['max_consec'] + 2))
    ms, me_ = date(d.year, d.month, 1), date(d.year, d.month, calendar.monthrange(d.year, d.month)[1])
    out = []
    for u in team:
        if u.id == exclude_uid: continue
        c = cmap[u.id].get(d, '')
        if c and c != 'DOF': continue          # already working or on leave
        code = 'D' if kind == 'D' else 'N'
        trial = dict(cmap[u.id]); trial[d] = code
        v = rule_violations(u, trial, d - timedelta(days=1), d + timedelta(days=cfg['max_consec'] + 1), cfg)
        v = [x for x in v if x['rule'] != 'hours']
        hrs = 0; x = ms
        while x <= me_:
            k = _kind(cmap[u.id].get(x, ''))
            hrs += (u.day_hours or 12) if k == 'D' else ((u.night_hours or 12) if k == 'N' else 0)
            x += timedelta(days=1)
        out.append(dict(user_id=u.id, name=u.name, office=office_of(u), current=c or '',
                        month_hours=hrs, ok=not v, issues=[i['msg'] for i in v]))
    out.sort(key=lambda r: (not r['ok'], r['month_hours'], r['name']))
    return out

@app.route('/api/replacements')
@admin_required
def api_replacements():
    d = date.fromisoformat(request.args['date'])
    kind = request.args.get('shift', 'D')
    ex = request.args.get('exclude', type=int)
    return jsonify(date=str(d), shift=kind, candidates=replacement_candidates(d, kind, ex))

@app.route('/api/absence', methods=['POST'])
@admin_required
def api_absence():
    """Mark an employee absent on a date; returns cover suggestions for the lost shift."""
    d   = request.get_json() or {}
    u   = db.session.get(User, int(d['user_id']))
    dt  = date.fromisoformat(d['date'])
    code= d.get('code', 'BL')
    if code not in SHIFTS: return jsonify(ok=False, error='Invalid code'), 400
    old = set_code(u, dt, code, 'absence', d.get('note', 'Marked absent'))
    db.session.commit()
    kind = _kind(old)
    notify_user(u, '📌 Shift changed', f'Your shift on {dt} was changed to {SHIFTS.get(code, {}).get("name", code)} by your manager.', email=False)
    return jsonify(ok=True, lost_shift=kind, old=old,
                   candidates=replacement_candidates(dt, kind, u.id) if kind else [])

@app.route('/api/cover', methods=['POST'])
@admin_required
def api_cover():
    d  = request.get_json() or {}
    u  = db.session.get(User, int(d['user_id']))
    dt = date.fromisoformat(d['date'])
    code = d.get('code') or 'D'
    if code not in SHIFTS: return jsonify(ok=False, error='Invalid code'), 400
    set_code(u, dt, code, 'cover', d.get('note', 'Covering absence'))
    db.session.commit()
    notify_user(u, f'📌 Shift assigned — {dt}',
                f'You have been assigned a {SHIFTS.get(code, {}).get("name", code)} shift on {dt} to cover a colleague.')
    return jsonify(ok=True)

@app.route('/api/schedule/publish', methods=['POST'])
@admin_required
def api_publish():
    d = request.get_json() or {}
    y, m = int(d['year']), int(d['month'])
    extra = (d.get('message') or '').strip()
    n = 0
    for u in User.query.filter_by(is_active=True, role='employee').all():
        if not Schedule.query.filter_by(user_id=u.id, year=y, month=m).first():
            continue
        notify_user(u, f'📅 Schedule for {MONTHS[m-1]} {y} is ready',
                    f'Your schedule for {MONTHS[m-1]} {y} is ready. Open Staff Scheduler → My Schedule.' + (f' {extra}' if extra else ''))
        n += 1
    log_bulk('publish', f'Published {MONTHS[m-1]} {y} — {n} people notified')
    db.session.commit()
    return jsonify(ok=True, notified=n)

@app.route('/api/changelog')
@admin_required
def api_changelog():
    q = ChangeLog.query
    if request.args.get('user_id'): q = q.filter_by(user_id=int(request.args['user_id']))
    if request.args.get('source'):  q = q.filter_by(source=request.args['source'])
    lim = min(int(request.args.get('limit', 300)), 2000)
    return jsonify([c.to_dict() for c in q.order_by(ChangeLog.ts.desc(), ChangeLog.id.desc()).limit(lim).all()])

@app.route('/api/schedule/copy-month', methods=['POST'])
@admin_required
def api_copy_month():
    """Fill a month from the previous one. mode='rotation' continues each person's cycle,
    mode='dates' copies day N → day N. Only empty cells are filled unless overwrite=true."""
    d  = request.get_json() or {}
    ty, tm = int(d['year']), int(d['month'])
    fy, fm = (ty, tm - 1) if tm > 1 else (ty - 1, 12)
    mode   = d.get('mode', 'rotation')
    over   = bool(d.get('overwrite'))
    cyc    = int(d.get('cycle') or cov_settings()['cycle_len'] or 4)
    fdays, tdays = calendar.monthrange(fy, fm)[1], calendar.monthrange(ty, tm)[1]
    users = User.query.filter_by(is_active=True, role='employee').all()
    filled = 0
    for u in users:
        src = {s.day: s.shift_code for s in Schedule.query.filter_by(user_id=u.id, year=fy, month=fm).all()}
        if not src: continue
        dst = {s.day: s for s in Schedule.query.filter_by(user_id=u.id, year=ty, month=tm).all()}
        for j in range(1, tdays + 1):
            if j in dst and not over: continue
            code = ''
            if mode == 'dates':
                code = src.get(j, '') if j <= fdays else ''
                if code in LEAVE_CODES: code = ''
            else:
                k = fdays + j            # same position in the cycle, inside the source month
                while k > fdays: k -= cyc
                while k >= 1:
                    c = src.get(k, '')
                    if c in LEAVE_CODES:  # leave isn't part of the rotation → look one cycle back
                        k -= cyc; continue
                    code = c; break
            if not code: continue
            set_code(u, date(ty, tm, j), code, 'copy', f'Copied from {MONTHS[fm-1]} ({mode})')
            filled += 1
    db.session.commit()
    return jsonify(ok=True, filled=filled)

# ── Export for the Team Performance Dashboard ──
def _export_token():
    t = AppSettings.get('export_token', '')
    if not t:
        import secrets
        t = secrets.token_urlsafe(24); AppSettings.put('export_token', t)
    return t

@app.route('/api/export/token', methods=['GET', 'POST'])
@admin_required
def api_export_token():
    if request.method == 'POST':
        import secrets
        AppSettings.put('export_token', secrets.token_urlsafe(24))
    return jsonify(token=_export_token(), url=request.host_url.rstrip('/') + '/api/export/schedule')

@app.route('/api/export/schedule', methods=['GET', 'OPTIONS'])
def api_export_schedule():
    """Read-only JSON for the offline dashboard. Auth: ?token= or X-Export-Token header."""
    from flask import Response
    hdr = {'Access-Control-Allow-Origin': '*', 'Access-Control-Allow-Headers': 'X-Export-Token',
           'Access-Control-Allow-Methods': 'GET, OPTIONS', 'Cache-Control': 'no-store'}
    if request.method == 'OPTIONS':
        return Response('', 204, hdr)
    tok = request.headers.get('X-Export-Token') or request.args.get('token', '')
    real = AppSettings.get('export_token', '')
    import hmac
    if not real or not hmac.compare_digest(tok, real):
        return Response(json.dumps({'error': 'invalid token'}), 401, hdr, mimetype='application/json')
    gsheet_auto_sync()
    today = _local_today()
    y = request.args.get('year', type=int) or today.year
    m = request.args.get('month', type=int) or today.month
    months = max(1, min(int(request.args.get('months', 1)), 12))
    cfg = cov_settings()
    out = dict(generated=datetime.utcnow().isoformat() + 'Z', excluded_rule=cfg['excluded'],
               shift_codes=CYR_CODES, months=[])
    for i in range(months):
        mm, yy = m - i, y
        while mm < 1: mm += 12; yy -= 1
        nd = calendar.monthrange(yy, mm)[1]
        emps = []
        for u in team_users(cfg=cfg):
            _all = Schedule.query.filter_by(user_id=u.id, year=yy, month=mm).all()
            rows = {s.day: s.shift_code for s in _all}
            colors = {str(s.day): s.color for s in _all if s.color}
            shifts = {str(dd): rows.get(dd, '') for dd in range(1, nd + 1)}
            worked = sum(1 for c in rows.values() if _kind(c))
            emps.append(dict(name=u.name, username=u.username, office=office_of(u),
                             department=u.department or '', shifts=shifts,
                             shifts_cyr={k: CYR_CODES.get(v, v) for k, v in shifts.items()},
                             colors=colors,
                             days_worked=worked,
                             day_shifts=sum(1 for c in rows.values() if _kind(c) == 'D'),
                             night_shifts=sum(1 for c in rows.values() if _kind(c) == 'N'),
                             sick=sum(1 for c in rows.values() if c == 'BL'),
                             vacation=sum(1 for c in rows.values() if c in ('OO', 'OS'))))
        cov = compute_coverage(yy, mm)
        out['months'].append(dict(year=yy, month=mm, days=nd, employees=emps,
            coverage=[dict(date=r['date'], D=r['D'], N=r['N'], D_short=r['D_short'], N_short=r['N_short'])
                      for r in cov['days']],
            changes=[c.to_dict() for c in ChangeLog.query.filter(
                ChangeLog.date >= date(yy, mm, 1), ChangeLog.date <= date(yy, mm, nd)).order_by(ChangeLog.ts).all()
                if c.source in ('absence', 'cover', 'swap')]))
    return Response(json.dumps(out, ensure_ascii=False), 200, hdr, mimetype='application/json')

@app.route('/api/security-check')
@admin_required
def api_security_check():
    weak = []
    for u in User.query.filter_by(is_active=True).all():
        if not u.password_hash:
            weak.append(dict(id=u.id, name=u.name, username=u.username, issue='no password (cannot log in)'))
        elif any(check_password_hash(u.password_hash, w) for w in ('pass123', 'admin123', '123456', '1234')):
            weak.append(dict(id=u.id, name=u.name, username=u.username, issue='default/weak password'))
    return jsonify(weak=weak)


# ── Personal calendar feed (iPhone / Google Calendar subscription) ──
def _ics_token(u, regen=False):
    import secrets
    k = f'ics_{u.id}'
    t = AppSettings.get(k, '')
    if not t or regen:
        t = secrets.token_urlsafe(18); AppSettings.put(k, t)
    return t

@app.route('/api/my-calendar', methods=['GET', 'POST'])
@login_required
def api_my_calendar():
    u = current_user()
    t = _ics_token(u, regen=request.method == 'POST')
    base = request.host_url.rstrip('/').replace('http://', 'https://') if os.environ.get('RENDER') else request.host_url.rstrip('/')
    url = f'{base}/cal/{t}.ics'
    return jsonify(url=url, webcal=url.replace('https://', 'webcal://').replace('http://', 'webcal://'))

@app.route('/cal/<token>.ics')
def ics_feed(token):
    from flask import Response
    row = AppSettings.query.filter(AppSettings.key.like('ics_%'), AppSettings.value == token).first()
    if not row: return Response('Not found', 404)
    u = db.session.get(User, int(row.key[4:]))
    if not u: return Response('Not found', 404)
    start = date.today().replace(day=1) - timedelta(days=62)
    rows = Schedule.query.filter_by(user_id=u.id).all()
    ev = []
    stamp = datetime.utcnow().strftime('%Y%m%dT%H%M%SZ')
    for sc in rows:
        try: d = date(sc.year, sc.month, sc.day)
        except ValueError: continue
        if d < start: continue
        code = sc.shift_code; info = SHIFTS.get(code, {})
        k = _kind(code)
        if k == 'D':
            a, b = datetime.combine(d, datetime.min.time()) + timedelta(hours=9), datetime.combine(d, datetime.min.time()) + timedelta(hours=21)
            line = [f'DTSTART:{a:%Y%m%dT%H%M%S}', f'DTEND:{b:%Y%m%dT%H%M%S}']
        elif k == 'N':
            a = datetime.combine(d, datetime.min.time()) + timedelta(hours=21); b = a + timedelta(hours=12)
            line = [f'DTSTART:{a:%Y%m%dT%H%M%S}', f'DTEND:{b:%Y%m%dT%H%M%S}']
        elif code in ('BL', 'OO', 'OS'):
            line = [f'DTSTART;VALUE=DATE:{d:%Y%m%d}', f'DTEND;VALUE=DATE:{d + timedelta(days=1):%Y%m%d}']
        else:
            continue
        ev += ['BEGIN:VEVENT', f'UID:sched-{u.id}-{d:%Y%m%d}@staff-scheduler', f'DTSTAMP:{stamp}', *line,
               f"SUMMARY:{info.get('icon', '')} {info.get('name', code)} shift", 'END:VEVENT']
    body = '\r\n'.join(['BEGIN:VCALENDAR', 'VERSION:2.0', 'PRODID:-//Staff Scheduler//EN',
                         'CALSCALE:GREGORIAN', f'X-WR-CALNAME:My shifts — {u.name}',
                         'REFRESH-INTERVAL;VALUE=DURATION:PT6H', *ev, 'END:VCALENDAR']) + '\r\n'
    return Response(body, mimetype='text/calendar', headers={'Cache-Control': 'no-store'})

# ─────────────────────────────────────────────
# DB SEED
# ─────────────────────────────────────────────
def seed_db():
    if User.query.first():
        return
    # Seed email settings
    defaults = {
        'smtp_server':   'smtp.gmail.com',
        'smtp_port':     '587',
        'smtp_user':     os.environ.get('SMTP_USER', ''),
        'smtp_pass':     '',
        'from_name':     'David Gerges',
        'email_enabled': 'false',
        'day_hours':     '12',
        'night_hours':   '12',
        'ntfy_topic':    'staff-david-2026',
    }
    for k, v in defaults.items():
        AppSettings.put(k, v)

    admin = User(name='David Gerges', username='admin', role='admin',
                 email='davidgerges1510@gmail.com', color='#1a9e9e')
    admin.set_password(os.environ.get('ADMIN_PASSWORD') or None)
    db.session.add(admin)

    employees = [
        ('Arakelyan Hayk',      'arakelyan'),
        ('Pier Nuri',           'pier'),
        ('Christina Kaprielian','christina'),
        ('Ahmad Nada',          'ahmad'),
        ('Rogeh Akobjian',      'rogeh'),
        ('Jamcosian Sarin',     'jamcosian'),
        ('Mardigian Nanor',     'mardigian'),
        ('Kasbar Mike',         'kasbar'),
        ('Boyajian Nareg',      'boyajian'),
        ('Obaid Ali',           'obaid'),
        ('Khalil Rahaj Bilal',  'khalil'),
        ('Ali Taleb',           'alitaleb'),
    ]
    emp_objs = []
    for i, (name, uname) in enumerate(employees):
        emp = User(name=name, username=uname, email='', role='employee',
                   color=COLORS[i % len(COLORS)], sort_order=i)
        emp.set_password(None)   # admin sets each password
        db.session.add(emp)
        emp_objs.append(emp)
    db.session.commit()

    # Seed November 2026 schedule from Excel data
    SCHEDULE_DATA = {
        'Arakelyan Hayk': {2:'NSS',3:'NSS',4:'DOF',5:'DOF',6:'DSS',7:'DSS',10:'NSS',11:'NSS',15:'DSS',18:'NSS',19:'NSS',22:'DSS',23:'DSS',26:'NSS',27:'NSS',30:'DSS'},
        'Pier Nuri': {1:'D',2:'D',3:'D',4:'D',5:'D',6:'D',7:'OO',8:'OO',9:'OO',10:'OO',11:'OO',12:'OO',13:'OO',14:'OO',15:'OO',16:'N',17:'N',20:'D',21:'D',22:'D',24:'N',25:'N',28:'D',29:'D',30:'D'},
        'Christina Kaprielian': {2:'DOF',3:'N',4:'N',7:'N',8:'N',9:'N',11:'N',14:'DOF',15:'D',16:'DOF',17:'D',19:'N',20:'N',23:'D',24:'D',26:'D',29:'DOF',30:'N'},
        'Ahmad Nada': {2:'D',4:'D',5:'D',6:'D',7:'D',8:'D',10:'D',11:'D',12:'D',13:'D',14:'D',15:'D',17:'D',18:'D',20:'D',21:'D',22:'D',24:'D',25:'D',27:'D',28:'D',29:'D'},
        'Rogeh Akobjian': {1:'BL',2:'BL',3:'BL',4:'BL',5:'D',6:'N',9:'N',13:'N',16:'N',19:'D',20:'N',22:'N',24:'N',26:'D',27:'N',29:'N',30:'N'},
        'Jamcosian Sarin': {1:'D',2:'D',4:'D',7:'D',8:'D',10:'D',11:'N',14:'N',15:'N',18:'D',20:'N',23:'D',24:'D',25:'D',27:'D',29:'D',30:'D'},
        'Mardigian Nanor': {3:'D',4:'D',5:'DOF',6:'D',9:'D',11:'D',12:'D',14:'D',16:'D',17:'D',20:'DOF',21:'D',22:'D',24:'D',25:'D',26:'D',28:'D',31:'D'},
        'Kasbar Mike': {1:'N',4:'N',5:'N',6:'N',7:'N',8:'N',11:'N',12:'N',13:'N',15:'D',16:'N',18:'D',19:'D',20:'N',21:'N',23:'N',24:'N',25:'N',26:'N',28:'N',29:'N',30:'N'},
        'Boyajian Nareg': {1:'N',4:'N',5:'N',8:'D',9:'N',12:'N',13:'N',16:'N',17:'N',20:'N',21:'N',24:'N',25:'N',28:'N',29:'N'},
        'Obaid Ali': {3:'DS',4:'DS',5:'DS',7:'NS',8:'NS',9:'NS',11:'DS',12:'DS',13:'DS',15:'NS',16:'NS',17:'NS',20:'DS',21:'DS',22:'DS',24:'DS',25:'DS',26:'DS',28:'NS',29:'NS'},
        'Khalil Rahaj Bilal': {2:'DS',3:'DS',6:'NS',7:'NS',8:'NS',10:'NS',11:'NS',13:'NS',14:'NS',16:'DS',17:'DS',20:'NS',21:'NS',23:'NS',24:'NS',25:'NS',27:'NS',28:'NS',30:'NS'},
        'Ali Taleb': {14:'DS',15:'DS',18:'NS',19:'NS',22:'DS',23:'DS',26:'NS',27:'NS',30:'DS'},
    }
    for emp in emp_objs:
        sched = SCHEDULE_DATA.get(emp.name.strip(), {})
        for day, shift_code in sched.items():
            try:
                s = Schedule(user_id=emp.id, year=2026, month=11, day=day, shift=shift_code)
                db.session.add(s)
            except Exception:
                pass
    db.session.commit()

# ─────────────────────────────────────────────
# STARTUP
# ─────────────────────────────────────────────
def upgrade_db():
    """Add missing columns to existing database (safe migration)"""
    cols = [
        ('day_hours',   'ALTER TABLE "user" ADD COLUMN day_hours FLOAT DEFAULT 12.0'),
        ('night_hours', 'ALTER TABLE "user" ADD COLUMN night_hours FLOAT DEFAULT 12.0'),
        ('sort_order',  'ALTER TABLE "user" ADD COLUMN sort_order INTEGER DEFAULT 0'),
        ('sch_hours',   'ALTER TABLE schedule ADD COLUMN hours FLOAT'),
        ('sch_color',   'ALTER TABLE schedule ADD COLUMN color VARCHAR(20)'),
        ('sch_tcolor',  'ALTER TABLE schedule ADD COLUMN text_color VARCHAR(20)'),
        ('ntfy_topic',       'ALTER TABLE "user" ADD COLUMN ntfy_topic VARCHAR(100) DEFAULT \'\''),
        ('telegram_chat_id', 'ALTER TABLE "user" ADD COLUMN telegram_chat_id VARCHAR(50) DEFAULT \'\''),
    ]
    with db.engine.connect() as conn:
        for col, sql in cols:
            try:
                conn.execute(db.text(sql))
                conn.commit()
                print(f"✅ Added column {col}")
            except Exception:
                conn.rollback()

try:
    with app.app_context():
        os.makedirs(os.path.join(basedir, 'instance'), exist_ok=True)
        db.create_all()
        upgrade_db()
        seed_db()
        _adm = User.query.filter_by(role='admin').first()
        if _adm and not _adm.password_hash and os.environ.get('ADMIN_PASSWORD'):
            _adm.set_password(os.environ['ADMIN_PASSWORD']); db.session.commit()
            print('✅ Admin password set from ADMIN_PASSWORD')
        print("✅ Database initialized successfully")
except Exception as _startup_err:
    import traceback
    print(f"❌ Startup error: {_startup_err}")
    traceback.print_exc()

if __name__ == '__main__':
    import socket
    hostname = socket.gethostname()
    try:
        local_ip = socket.gethostbyname(hostname)
    except Exception:
        local_ip = '127.0.0.1'
    print(f'\n{"="*50}')
    print(f'  Staff Scheduler System')
    print(f'  Local:   http://127.0.0.1:5000')
    print(f'  Network: http://{local_ip}:5000')
    print(f'  Admin login: username=admin (password from ADMIN_PASSWORD env)')
    print(f'{"="*50}\n')
    app.run(host='0.0.0.0', port=5000, debug=False)
