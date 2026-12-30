// SPDX-License-Identifier: Apache-2.0
//! The encoder's tree walk and the wire table of a plan's printable tree.

use std::collections::HashMap;

use krishiv_exec::planner::ExplainNode;

use crate::encode::index;
use crate::error::Result;
use crate::proto as pb;

/// The printable tree `root` as a post-order table, and its root's index.
pub(crate) fn explain_table(root: &ExplainNode) -> Result<(Vec<pb::ExplainNode>, u32)> {
    let order = post_order(root, |n| n.children.iter().collect());
    let mut table = Vec::with_capacity(order.len());
    let mut ids: HashMap<*const ExplainNode, u32> = HashMap::new();
    for node in &order {
        let children = node
            .children
            .iter()
            .map(|c| ids[&std::ptr::from_ref(c)])
            .collect();
        ids.insert(std::ptr::from_ref(*node), index(table.len())?);
        table.push(pb::ExplainNode {
            name: node.name.clone(),
            detail: node.detail.clone(),
            children,
        });
    }
    let at = ids[&std::ptr::from_ref(root)];
    Ok((table, at))
}

/// `root` and everything below it, children before parents.
pub(crate) fn post_order<'a, T>(root: &'a T, children: impl Fn(&'a T) -> Vec<&'a T>) -> Vec<&'a T> {
    let mut out = Vec::new();
    let mut stack = vec![(root, false)];
    while let Some((node, done)) = stack.pop() {
        if done {
            out.push(node);
        } else {
            stack.push((node, true));
            // Reversed, so the first child is written first.
            stack.extend(children(node).into_iter().rev().map(|c| (c, false)));
        }
    }
    out
}
