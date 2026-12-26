import {action, actions} from '/assets/datastar-1.0.5.js'

action({name:'watchBoard', apply(ctx) {
    const {el, cleanups} = ctx
    const controller = new AbortController()
    const notice = el.querySelector('#notice')
    const pending = new Map()
    el.classList.add('enhanced')
    el.addEventListener('change', ({target}) => {
        const {action, method} = target.form
        const desired = target.checked
        const previous = pending.get(action) ?? Promise.resolve()
        const write = previous.then(async () => {
            try {
                const response = await fetch(action, {
                    method, signal: controller.signal,
                    headers: {'Datastar-Request':'true'},
                    body: new URLSearchParams({done: String(desired)})
                })
                if (!response.ok) throw new Error()
                notice.textContent = ''
            } catch {
                if (controller.signal.aborted || pending.get(action) !== write) return
                target.checked = target.defaultChecked
                notice.textContent = 'Update failed. Reload to check the latest state.'
            } finally {
                if (pending.get(action) === write) pending.delete(action)
            }
        })
        pending.set(action, write)
    }, {signal: controller.signal})
    cleanups.set('board', () => controller.abort())
    actions.get(ctx, el.dataset.liveUrl, {
        requestCancellation: controller, filterSignals: {include:/^$/},
        openWhenHidden:true, retry:'always', retryInterval:250
    }).catch(() => {
        el.classList.remove('enhanced')
        controller.abort()
        notice.textContent = 'Disconnected. Use Save or reload to reconnect.'
    })
}})
