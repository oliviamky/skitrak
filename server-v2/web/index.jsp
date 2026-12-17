<%@ page contentType="text/html;charset=UTF-8" language="java" %>
<html>
<head>
    <title>CS6650 Lab 2 - Ski Resort API</title>
</head>
<body>
    <h1>Ski Resort API</h1>
    <p>Lab 2 Servlet is running!</p>
    <p>Current time: <%= new java.util.Date() %></p>
    <h2>API Endpoints:</h2>
    <ul>
        <li>GET
/skiers/{resortID}/seasons/{seasonID}/days/{dayID}/skiers/{skierID}</li>
        <li>POST
/skiers/{resortID}/seasons/{seasonID}/days/{dayID}/skiers/{skierID}</li>
    </ul>
    <h2>Dashboard</h2>
    <pre id="dashboard" aria-live="polite">Loading dashboard…</pre>
    <script>
    async function refreshDashboard() {
        const panel = document.getElementById('dashboard');
        try {
            const response = await fetch('dashboard', {cache: 'no-store'});
            if (!response.ok) throw new Error();
            const snapshot = await response.json();
            panel.textContent = [
                'Source: ' + response.headers.get('X-Data-Source'),
                'Age: ' + Math.max(0, Math.floor((Date.now() - snapshot.generatedAtMs) / 1000)) + ' seconds',
                'Window: ' + snapshot.startTime + ' to ' + snapshot.endTime,
                'Active skiers: ' + snapshot.data.activeSkiers,
                'Most active resorts: ' + snapshot.data.mostActiveResorts.map(r => r.resortID + ' (' + r.totalSwipes + ')').join(', ')
            ].join('\n');
        } catch (e) {
            panel.textContent = 'Dashboard data temporarily unavailable. Try again later.';
        } finally {
            setTimeout(refreshDashboard, 10000);
        }
    }
    refreshDashboard();
    </script>
</body>
</html>