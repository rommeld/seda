import { action, actions } from 'datastar'

const events = 'datastar-fetch'

action({ name: 'chatLive', apply(ctx) {
    const { el, cleanups } = ctx
    const status = el.querySelector('#connection')
    const button = el.querySelector('#reconnect')
    const timeline = el.querySelector('#timeline')
    const announcements = el.querySelector('#announcements')
    const completed = () => [...timeline.querySelectorAll('li')].filter(row =>
        row.querySelector('small')?.textContent.includes('reply to') && row.querySelector('span').textContent === 'Complete')
    let known = new Set(completed().map(row => row.id))
    const observer = new MutationObserver(() => {
        const rows = completed()
        const fresh = rows.filter(row => !known.has(row.id))
        known = new Set(rows.map(row => row.id))
        if (fresh.length) announcements.textContent = fresh.map(row =>
            `${row.querySelector('strong').textContent} completed ${row.querySelector('small').textContent}`).join('. ')
    })
    observer.observe(timeline, { childList: true, subtree: true, characterData: true })
    let active
    let lost = false
    const accessLost = () => {
        lost = true
        status.textContent = 'Access lost'
        button.hidden = true
        active?.abort()
        el.querySelector('#timeline').replaceChildren()
        el.querySelector('#attachments')?.remove()
        announcements.replaceChildren()
    }
    const update = ({ detail }) => {
        if (detail.el !== el) return
        if (detail.type === 'retrying') status.textContent = 'Reconnecting'
        if (detail.type !== 'datastar-patch-signals') return
        try {
            const signals = JSON.parse(detail.argsRaw.signals)
            if (signals?.chatAccessLost === true) accessLost()
            else if (!lost && signals?.chatCurrent === true) status.textContent = 'Current'
        } catch { /* Datastar owns signal patching. */ }
    }
    const connect = async () => {
        if (lost || active) return
        const controller = active = new AbortController()
        button.hidden = true
        status.textContent = 'Connecting'
        try {
            await actions.get(ctx, el.dataset.liveUrl, {
                filterSignals: { include: /^$/ },
                openWhenHidden: true,
                requestCancellation: controller,
                retry: 'always', retryMaxCount: 2, retryInterval: 250,
            })
            if (!controller.signal.aborted) accessLost()
        } catch {
            if (!controller.signal.aborted) button.hidden = false
        } finally {
            if (active === controller) active = undefined
        }
    }
    const offline = () => {
        if (status.textContent !== 'Current') return
        active?.abort()
        active = undefined
        void connect()
    }
    document.addEventListener(events, update)
    window.addEventListener('offline', offline)
    button.addEventListener('click', connect)
    cleanups.set('chatLive', () => {
        observer.disconnect()
        document.removeEventListener(events, update)
        window.removeEventListener('offline', offline)
        button.removeEventListener('click', connect)
        active?.abort()
    })
    void connect()
} })

const pending = new WeakSet()

action({ name: 'chatControl', async apply(ctx) {
    const { el } = ctx
    const action = el.action
    if (pending.has(el)) return
    pending.add(el)
    try {
        const response = await fetch(action, {
            method: 'POST', headers: { 'datastar-request': 'true' },
            body: new URLSearchParams(new FormData(el)),
        })
        if (!response.ok) throw new Error()
        if (response.status === 200) {
            const html = await response.text()
            if (el.isConnected && el.action === action) el.closest('li').outerHTML = html
        }
    } catch {
        document.querySelector('#announcements').textContent = 'Could not confirm the action. Refresh to check the reply.'
    } finally {
        pending.delete(el)
    }
} })

action({ name: 'chatSend', async apply(ctx) {
    const { el, cleanups } = ctx
    if (pending.has(el)) return
    pending.add(el)
    const status = el.querySelector('[data-send-status]')
    status.textContent = 'Sending'
    const submit = el.querySelector('button[type="submit"]')
    const message = el.elements.message
    const controller = new AbortController()
    cleanups.set('chatSend', () => controller.abort())
    let conflict = false
    const update = ({ detail }) => {
        if (detail.el === el && detail.type === 'error') conflict = detail.argsRaw.status === '409'
    }
    document.addEventListener(events, update)
    try {
        const response = actions.post(ctx, el.getAttribute('action'), {
            contentType: 'form', retry: 'never', requestCancellation: controller,
        })
        submit.disabled = true
        message.readOnly = true
        await response
    } catch {
        // Keep the draft and key if the request or response was lost.
    } finally {
        document.removeEventListener(events, update)
        cleanups.delete('chatSend')
        pending.delete(el)
        submit.disabled = false
        message.readOnly = false
        if (el.isConnected) status.textContent = conflict
            ? 'This submission key already has a different message.'
            : 'No acknowledgement. Retry the same message.'
    }
} })
