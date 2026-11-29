════════════════════════════════════════════════
   STAFF SCHEDULER SYSTEM — Setup Guide
════════════════════════════════════════════════

REQUIREMENTS
────────────
• Python 3.8 or higher  →  https://www.python.org/downloads/
• Internet connection (first run only, to install packages)

HOW TO RUN
──────────
1. Double-click  run.bat
2. Wait for it to install packages (first time only)
3. Open your browser and go to:
   http://localhost:5000

SHARE WITH YOUR TEAM
─────────────────────
When the system starts, it shows your IP address, e.g.:
  Network: http://192.168.1.10:5000

Share this address with your employees — they can open
it from any phone or computer on the same WiFi network.

DEFAULT ACCOUNTS
────────────────
  Admin:    username=admin      first login: leave password empty, then choose a new one

⚠️  Change all passwords after first login!

ADDING EMPLOYEES
────────────────
1. Login as admin
2. Go to Employees → Add Employee
3. Fill in name, username, and password
4. The employee can login from any device

EMAIL NOTIFICATIONS (OPTIONAL)
────────────────────────────────
To send email notifications to employees:
1. Go to Settings → Email Notifications
2. Enable email and enter your Gmail details:
   - SMTP Server: smtp.gmail.com
   - SMTP Port:   587
   - Email:       your Gmail address
   - Password:    Gmail App Password (NOT your normal password)

How to get Gmail App Password:
   Google Account → Security → 2-Step Verification → App Passwords
   Create an app password for "Mail"

FEATURES
────────
Admin:
  ✅ View team dashboard with statistics
  ✅ Edit any employee's schedule (click any cell)
  ✅ Approve / reject leave, swap, and draft requests
  ✅ Add, edit, delete employees
  ✅ Set employee passwords
  ✅ Email notifications on decisions

Employee:
  ✅ View personal schedule (monthly calendar)
  ✅ View team schedule (read-only)
  ✅ Submit leave requests (annual / sick / personal)
  ✅ Submit shift swap requests with a colleague
  ✅ Propose schedule changes (draft — admin must approve)
  ✅ Receive in-app notifications
  ✅ Receive email notifications on decisions
  ✅ Change own password

════════════════════════════════════════════════
